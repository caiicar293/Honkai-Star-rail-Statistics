import polars as pl
from appearance_stats_helpers import (
    gear_on_chars, list_stats_exprs, gear_stats_exprs,
    appearance_rate_expr, usage_rate_expr,
    sustain_pct_expr, full_clear_rate_expr, sustain_flag_expr,
    eidolon_pct_exprs,
)
import os
import orjson
from itertools import chain, combinations_with_replacement
import matplotlib.pyplot as plt
import polars.selectors as cs
from dotenv import load_dotenv
import duckdb

load_dotenv()

pl.Config.set_tbl_rows(100)
pl.Config.set_tbl_cols(-1)
pl.Config.set_fmt_str_lengths(100)


class HonkaiStatistics_V2_APOC_Batch:
    def __init__(self, version, floor, node=0, by_ed=None, by_ed_start=0, by_ed_end=6, by_Scores=0, by_ed_inclusive=False,
                 by_ed_inclusive_combined=False, by_char=None, by_Scores_combined=0,
                 not_char=False, sustain_condition=None, star_num=None, is_starward=True):

        self.version, self.floor, self.node, self.star_num, self.is_starward = version, floor, node, star_num, is_starward
        self.by_ed_start, self.by_ed_end, self.by_ed = by_ed_start, by_ed_end, by_ed
        self.by_Scores = by_Scores
        self.by_ed_inclusive = by_ed_inclusive
        self.by_ed_inclusive_combined = by_ed_inclusive_combined
        self.by_Scores_combined = by_Scores_combined
        self.key = "APOC_VERSIONS"
        self.folder = "raw_data"

        self.lazy_frames = []
        self.char_lazy_frames = []

        self._build_lazy_sequences()

    # ------------------------------------------------------------------
    # Schema helper — check once, cache the result
    # ------------------------------------------------------------------
    def _schema_has_starward(self, lf: pl.LazyFrame) -> bool:
        """Return True if the LazyFrame schema contains an 'is_starward' column."""
        return "is_starward" in lf.collect_schema().names()

    # ------------------------------------------------------------------
    # Data loading
    # ------------------------------------------------------------------
    def _load_data(self, version):
        path = os.path.join(self.folder, f"{version}_as.parquet")
        path2 = os.path.join(self.folder, f"{version}_char.parquet")

        # 1. Download and convert to parquet if it doesn't exist yet
        if not os.path.exists(path):
            url = f"https://huggingface.co/datasets/LvlUrArti/MocData/resolve/main/{version}_as.csv"
            subset_cols =  ['uid', 'floor', 'node']
            
            os.makedirs(self.folder, exist_ok=True)
            pl.scan_csv(url).unique(subset=subset_cols).sink_parquet(path)

        # 2. Build the LazyFrame and apply filters
        stage_lf = pl.scan_parquet(path)

        
        if self.node in (0, "all"):
            floor_filter = pl.col("floor") == self.floor
        else:
            floor_filter = (pl.col("floor") == self.floor) & (pl.col("node") == self.node)

        stage_lf = stage_lf.filter(floor_filter)

        # 3. Apply common column transformations
        stage_lf = stage_lf.with_columns([
            pl.col("uid").cast(pl.String),
            cs.contains("cons").cast(pl.Float64),
            pl.lit(version).alias("version")
        ])

        if os.path.exists(path2):
            char_lf = pl.scan_parquet(path2)
        else:
            url = f"https://huggingface.co/datasets/LvlUrArti/MocData/resolve/main/{version}_char.csv"
            temp_df = pl.read_csv(url)
            os.makedirs(self.folder, exist_ok=True)
            temp_df.write_parquet(path2)
            char_lf = pl.scan_parquet(path2)

        char_lf = char_lf.with_columns([
            pl.col("uid").cast(pl.String),
            cs.contains("cons").cast(pl.Float64),
            pl.lit(version).alias("version")
        ])

        return stage_lf, char_lf

    # ------------------------------------------------------------------
    # Build lazy sequences
    # ------------------------------------------------------------------
    def _build_lazy_sequences(self):
        if self.version == "all":
            raw_val = os.getenv(self.key)
            if raw_val:
                versions = [v.strip() for v in raw_val.split(',') if v.strip()]
                for v in versions:
                    stage_lf, char_lf = self._load_data(v)
                    self.lazy_frames.append(stage_lf)
                    self.char_lazy_frames.append(char_lf)
        else:
            stage_lf, char_lf = self._load_data(self.version)
            self.lazy_frames.append(stage_lf)
            self.char_lazy_frames.append(char_lf)

        corrupt_bullets = ["â€¢", "Ã¢â‚¬Â¢"]
        clean_bullets = ["•", "•"]

        if self.lazy_frames:
            combined_stage = pl.concat(self.lazy_frames, how="vertical")
            combined_char = pl.concat(self.char_lazy_frames, how="vertical")

            lf = combined_stage.with_columns(
                cs.string().exclude("uid")
                .str.replace_many(corrupt_bullets, clean_bullets)
                .str.replace_all(r"\band\b", "&")
                .str.replace_all(r"^March 7th$", "Ice March 7th"),
            )

            char_lf = combined_char.with_columns(
                cs.string().exclude("uid")
                .str.replace_many(corrupt_bullets, clean_bullets)
                .str.replace_all(r"\band\b", "&")
                .str.replace_all(r"^March 7th$", "Ice March 7th"),
            )

        # Detect Starward Mode once here, store on self for use downstream
        self._has_starward_col = self._schema_has_starward(lf)

        # ------------------------------------------------------------------
        # Apply is_starward filter early — no scattered if-checks downstream
        # ------------------------------------------------------------------
        if self._has_starward_col:
            lf = lf.filter(pl.col("is_starward") == self.is_starward)

        with open('characters.json', 'rb') as f:
            info = orjson.loads(f.read())

        self.rol = pl.DataFrame([
            {"char": k, "is_limited": v.get('availability') == 'Limited 5*',
             "is_sustain": 'sustain' in v.get('role', []),
             "is_dps": bool(set(v.get('role', [])).intersection({"dps", "specialist"})),
             "sort_index": i}
            for i, (k, v) in enumerate(info.items())
        ]).lazy()

        if self.star_num:
            lf = lf.filter(pl.col("star_num") == self.star_num)

        char_cols = ["ch1", "ch2", "ch3", "ch4"]
        cons_cols = ["cons1", "cons2", "cons3", "cons4"]

        lf = lf.with_columns([pl.col(c).fill_null(-1) for c in cons_cols])

        limited_names = self.rol.filter(pl.col("is_limited")).select("char").collect().to_series().to_list()
        sustain_names = self.rol.filter(pl.col("is_sustain")).select("char").collect().to_series().to_list()
        dps_names = self.rol.filter(pl.col("is_dps")).select("char").collect().to_series().to_list()
        char_to_index = {
            row["char"]: row["sort_index"]
            for row in self.rol.collect().to_dicts()
        }
        
        row_max_stars_expr = (
            pl.when(pl.col("is_starward").is_not_null()).then(pl.lit(4)).otherwise(pl.lit(3))
            if self._has_starward_col else pl.lit(3)
        )
        
        lf = lf.with_columns([
            pl.max_horizontal([
                pl.when(pl.col(char_cols[i]).is_in(limited_names)).then(pl.col(cons_cols[i])).otherwise(0)
                for i in range(4)
            ]).alias("max_eidolon"),
            pl.any_horizontal([pl.col(c).is_in(sustain_names) for c in char_cols]).alias("has_sustain"),
            (pl.col('star_num') == row_max_stars_expr).alias("is_full_clear"),
        ])
        
        lf_single = lf.collect().lazy()
        # 5. AGGREGATE CHARACTERS (The "Unpivot" trick optimized)
        self.base_data = (
            lf_single.select([
                "uid", "round_num", "has_sustain", "version", "is_full_clear", 
                "max_eidolon", "node",
                pl.concat_list(char_cols).alias("Character"),
                pl.concat_list(cons_cols).alias("cons")
            ])
            .explode(["Character", "cons"])
            # OPTIMIZATION: Keep empty slots, just rename them
            .with_columns([
                pl.col("cons").fill_null(0).replace(-1, 0),
                pl.col("Character").fill_null("Empty Slot")
            ])
        )

        # Join gear data and CHECKPOINT the execution graph
        self.base_data = (
            self.base_data.join(
                char_lf, 
                left_on=["uid", 'Character', "version"], 
                right_on=["uid", 'name', "version"], 
                how="left"
            )
            .drop([c for c in ['phase', 'cons_right', 'level'] if c in self.base_data.collect_schema().names()])
            .with_columns([
                pl.col("weapon").fill_null("Info_not_found"),
                pl.col("artifacts").fill_null("Info_not_found"),
                pl.col("relics").fill_null("Info_not_found")
            ])
            .collect()  # <--- OPTIMIZATION: Materialize here so totals and per_eidolon don't recompute the join
            .lazy()     # Convert back to lazy for the downstream multi-branch aggregations
        )
        
        if self.by_ed_inclusive:
                            
            lf_single = lf_single.filter(pl.col("max_eidolon") == self.by_ed).with_columns(
                pl.lit(self.by_ed).alias("at_eidolon_level"),
                pl.lit(self.by_ed).alias("up_to_eidolon_level")
            )
            self.base_data = self.base_data.filter(pl.col("max_eidolon") == self.by_ed).with_columns(
                pl.lit(self.by_ed).alias("at_eidolon_level"),
                pl.lit(self.by_ed).alias("up_to_eidolon_level")
            )
                        
        elif self.by_ed == "all":
            
            eidolons = [0, 1, 2, 6]
            
            lf_frames = []
            char_lf_frames = []
            for eidolon_start, eidolon_end in combinations_with_replacement(eidolons, 2):
                df = lf_single.filter(
                    (pl.col('max_eidolon') >= eidolon_start) &
                    (pl.col('max_eidolon') <= eidolon_end)
                ).with_columns(
                    pl.lit(eidolon_start).alias("at_eidolon_level"),
                    pl.lit(eidolon_end).alias("up_to_eidolon_level")
                )
                lf_frames.append(df)
            
            
                df1 = self.base_data.filter(
                    (pl.col('max_eidolon') >= eidolon_start) &
                    (pl.col('max_eidolon') <= eidolon_end)
                ).with_columns(
                    pl.lit(eidolon_start).alias("at_eidolon_level"),
                    pl.lit(eidolon_end).alias("up_to_eidolon_level")
                )
                char_lf_frames.append(df1)
            lf_single = pl.concat(lf_frames, how="vertical")
            self.base_data = pl.concat(char_lf_frames, how="vertical")
                            
        else:
            
            lf_single = lf_single.filter(
                (pl.col('max_eidolon') >= self.by_ed_start) &
                (pl.col('max_eidolon') <= self.by_ed_end)
            ).with_columns(
                pl.lit(self.by_ed_start).alias("at_eidolon_level"),
                pl.lit(self.by_ed_end).alias("up_to_eidolon_level")
            )
            
            self.base_data = self.base_data.filter(
                    (pl.col('max_eidolon') >= self.by_ed_start) &
                    (pl.col('max_eidolon') <= self.by_ed_end)
                ).with_columns(
                    pl.lit(self.by_ed_start).alias("at_eidolon_level"),
                    pl.lit(self.by_ed_end).alias("up_to_eidolon_level")
                )

        self.lf = lf_single

        # ------------------------------------------------------------------
        # Combined (cross-node) logic
        # ------------------------------------------------------------------
        if self.node == 0 or self.node == "all":
            base_cols_for_n = ["uid", "version", "node", "round_num", "max_eidolon","has_sustain","is_full_clear"] + char_cols
            lf_base_for_combined = lf.select(base_cols_for_n)

            def _node_lf(node_num, scores_alias, ed_alias):
                return lf_base_for_combined.filter(pl.col("node") == node_num).select([
                    pl.col("uid"), pl.col("version"),
                    pl.concat_list(char_cols).alias(f"n{node_num}_chars").list.eval(
                        pl.element().sort_by(pl.element().replace_strict(char_to_index, default=999))),
                    pl.col("round_num").alias(scores_alias),
                    pl.col("max_eidolon").alias(ed_alias),
                    pl.col("has_sustain").alias(f"n{node_num}_has_sustain"),
                    pl.col("is_full_clear")
                ])

            # Assign node frames to local variables so DuckDB can resolve them
            n1 = _node_lf(1, "n1_Scores", "n1_max_ed")
            n2 = _node_lf(2, "n2_Scores", "n2_max_ed")

            join_keys = ["uid", "version", "is_full_clear"]
            join_on_sql = " AND ".join([f"n1.{k} = n2.{k}" for k in join_keys])

            if self._has_starward_col and self.is_starward:
                n3 = _node_lf(3, "n3_Scores", "n3_max_ed")
                join_on_n3_sql = " AND ".join([f"n1.{k} = n3.{k}" for k in join_keys])

                query = f"""
                SELECT 
                    n1.*,
                    n2.*,
                    n3.*,
                    (n1.n1_Scores + n2.n2_Scores + n3.n3_Scores) AS total_Scores,
                    GREATEST(n1.n1_max_ed, n2.n2_max_ed, n3.n3_max_ed) AS combined_max_ed
                FROM n1
                INNER JOIN n2 ON {join_on_sql}
                INNER JOIN n3 ON {join_on_n3_sql}
                """
            else:
                query = f"""
                SELECT 
                    n1.*,
                    n2.*,
                    (n1.n1_Scores + n2.n2_Scores) AS total_Scores,
                    GREATEST(n1.n1_max_ed, n2.n2_max_ed) AS combined_max_ed
                FROM n1
                INNER JOIN n2 ON {join_on_sql}
                """

            # .pl().lazy() converts DuckDB output back to a Polars LazyFrame zero-copy
            combined = duckdb.sql(query).pl().lazy()
            
            
            if self.by_ed_inclusive_combined:
                combined = combined.filter(pl.col("combined_max_ed") == self.by_ed)
            elif self.by_ed == "all":
                self.frames = []
                eidolons = [0, 1, 2, 6]

                for eidolon_start, eidolon_end in combinations_with_replacement(eidolons, 2):
                    df = combined.filter(
                        (pl.col('combined_max_ed') >= eidolon_start) &
                        (pl.col('combined_max_ed') <= eidolon_end)
                    ).with_columns(
                        pl.lit(eidolon_start).alias("at_eidolon_level"),
                        pl.lit(eidolon_end).alias("up_to_eidolon_level")
                    )
                    self.frames.append(df)
                combined = pl.concat(self.frames, how="vertical")
            else:
                combined = combined.filter(
                    (pl.col('combined_max_ed') >= self.by_ed_start) &
                    (pl.col('combined_max_ed') <= self.by_ed_end)
                ).with_columns(
                    pl.lit(self.by_ed_start).alias("at_eidolon_level"),
                    pl.lit(self.by_ed_end).alias("up_to_eidolon_level")
                )

            self.combined = combined.filter(pl.col("total_Scores") >= self.by_Scores_combined)
            self._process_combined_data(self.combined, char_cols, cons_cols, dps_names, char_to_index)

            # Collapse standard nodes into node=0 for the per-node aggregation.
            # Same condition: only include node 3 in the collapse when it actually exists for this query.
            if self.node!="all":
            
                df = self.lf.with_columns(pl.lit(0,dtype=pl.Int64).alias("node")
                                            )
                self.lf = df

        self._process_data(self.lf, char_lf, char_cols, cons_cols, dps_names, char_to_index)

    # ------------------------------------------------------------------
    # Per-node aggregation
    # ------------------------------------------------------------------
    def _process_data(self, lf, char_lf, char_cols, cons_cols, dps_names, char_to_index):
        # --- FIX 1 & 2: Rewritten agg helper to append Node 0 safely without erasing Node 1 & 2 ---
        def agg_with_node_all(df, group_keys):
            index_cols = group_keys
            # We must ignore 'node' so it doesn't get mathematically summed (1 + 2 = 3)
            ignore_cols = index_cols + ["node"]
            
            # 1. Base Aggregation: safely handle numeric and list sums
            agg_exprs = [
                (cs.numeric() & ~cs.by_name(*ignore_cols)).sum(),
                (cs.by_dtype(pl.List(pl.Int64)) & ~cs.by_name(*ignore_cols)).explode(),
                (cs.by_dtype(pl.List(pl.String)) & ~cs.by_name(*ignore_cols)).explode().unique()
            ]
            
            new = df.group_by(index_cols).agg(agg_exprs)

            # Selector for Planar_Set, Lightcones, and Relics columns 
            struct_selector = cs.starts_with("Planar_Set", "Lightcones", "Relics")
            struct_cols = df.select(struct_selector).columns
            
            # 2. Process each List(Struct) column individually and join back
            if struct_cols:
                for col in struct_cols:
                    processed_col = (
                        df.select(index_cols + [col])
                        .explode(col)
                        .drop_nulls(col) # Prevent unnesting errors on empty slots
                        .unnest(col)
                        .group_by(index_cols + ["name"])
                        .agg([
                            pl.col("count").sum(),
                            pl.col("Scores").explode(),
                            pl.col("Total_Sustains").sum(),
                            pl.col("Total_Full_Clears").sum(),# Flattens lists of scores # Flattens lists of scores
                        ])
                        .group_by(index_cols)
                        .agg(
                            **{col: pl.struct(["name", "count", "Scores","Total_Sustains","Total_Full_Clears"])}
                        )
                    )
                    
                    new = new.join(processed_col, on=index_cols, how="left")
            
            # 3. Create the Node 0 (Combined) rows and align column order
            res = new.with_columns(pl.lit(0, dtype=pl.Int64).alias("node"))
            res = res.select(df.columns) # Guarantee exact schema order
            
            # 4. Return Original (Nodes 1 & 2) appended with Combined (Node 0)
            return pl.concat([df, res], how="vertical")
        
        
        # 5. AGGREGATE CHARACTERS (The "Unpivot" trick optimized)
        base_data = self.base_data.collect().lazy()

        def get_performance_stats(df, group_keys):
            keys = list(set(group_keys + ["version", "at_eidolon_level", "up_to_eidolon_level", "node"]))

            def rollup_gear(df, gear_col, alias):
                return (
                    df.group_by(keys + [gear_col])
                    .agg([
                        pl.len().alias("count"),  # OPTIMIZATION: pl.len() is faster than pl.count("uid")
                        pl.col("round_num").alias("Scores"),
                        pl.col("has_sustain").sum().alias("Total_Sustains"),
                        pl.col("is_full_clear").sum().alias("Total_Full_Clears") 
                    ])
                    .group_by(keys)
                    .agg(
                        pl.struct([
                            pl.col(gear_col).alias("name"), 
                            "count", 
                            "Scores",
                            "Total_Sustains",
                            "Total_Full_Clears"
                        ]).alias(alias)
                    )
                )

            # Because df is lazy and cached, Polars CSE will execute these 4 branches highly concurrently
            w_df = rollup_gear(df, "weapon", "Lightcones")
            a_df = rollup_gear(df, "artifacts", "Relics")
            r_df = rollup_gear(df, "relics", "Planar_Set")

            is_eidolon = "cons" in keys
            base_stats = df.group_by(keys).agg([
                pl.len().alias("Samples" if is_eidolon else "Total_Samples"),
                pl.col("round_num").alias("Scores" if is_eidolon else "Total_Scores"),
                pl.col("has_sustain").sum().alias("Sustains" if is_eidolon else "Total_Sustains"),
                pl.col("is_full_clear").sum().alias("Full_Clears" if is_eidolon else "Total_Full_Clears"),
            
            ])

            return (
                base_stats
                .join(w_df, on=keys, how="left")
                .join(a_df, on=keys, how="left")
                .join(r_df, on=keys, how="left")
            )

        totals = get_performance_stats(base_data, ["Character"])

        per_eidolon = (
            get_performance_stats(base_data, ["Character", "cons"])
            # OPTIMIZATION: pl.format is vastly faster than cast + concat
            .with_columns(pl.format("Eidolon {}", pl.col("cons").cast(pl.Int64)).alias("Eidolon_Level"))
            
        )

        # 1. Define the exact string representations in your Eidolon_Level column
        eidolon_levels = [f"Eidolon {i}" for i in range(7)]
        # Generates: ['Eidolon 0', 'Eidolon 1', ..., 'Eidolon 6']

        # 2. Target columns (handles primitive, list, and list[struct] types seamlessly)
        values_to_pivot = [
            "Samples", "Scores", "Sustains", 
            "Full_Clears", "Lightcones", "Relics", "Planar_Set"
        ]

        index_cols = [
            "version", "at_eidolon_level", 
            "up_to_eidolon_level", "node", "Character"
        ]

        # 3. Perform group_by aggregation
        pivoted = per_eidolon.group_by(index_cols).agg([
            pl.col(val)
            .filter(pl.col("Eidolon_Level") == lvl)
            .first()
            .alias(f"{val}_{lvl}")
            for lvl in eidolon_levels
            for val in values_to_pivot
        ])
 

        final_df = (
            totals
            .join(pivoted, on=index_cols, how="left")
        )

        eidolon_cols = sorted([c for c in final_df.collect_schema() if "Eidolon" in c])
        header_cols = [
            "version", "at_eidolon_level", "up_to_eidolon_level", "node", "Character", 
            "Total_Samples", "Total_Scores", "Total_Sustains", "Total_Full_Clears",
             "Lightcones", "Relics", "Planar_Set"
        ]
        self.char_stats = final_df.select(header_cols + eidolon_cols).collect()

        self.team_stats = (
            lf.collect().lazy().with_columns(pl.concat_list(char_cols).list.drop_nulls().alias("temp_team"))
            .with_columns(
                pl.col("temp_team").list.eval(
                    pl.element().sort_by(pl.element().replace_strict(char_to_index, default=999))
                ).alias("team_key")
            )
            .group_by(["version", "at_eidolon_level", "up_to_eidolon_level", "node", "team_key"])
            .agg([
                pl.count("uid").alias("Samples"),
                pl.col("round_num").alias("Scores"),
              
                pl.col("is_full_clear").sum().alias("Total_Full_Clears"),
                pl.col("has_sustain").sum().alias("Total_Sustains")
            ]).with_columns(
                pl.col("team_key")
                .list.eval(pl.element().filter(pl.element().is_in(dps_names) & pl.element().is_not_null()))
                .alias("archetype_key")
            )
            .collect()
        )

        self.archetypes_stats = (
            self.team_stats
            .group_by(["version", "at_eidolon_level", "up_to_eidolon_level", "node", "archetype_key"])
            .agg([
                pl.col("Samples").sum(),
                pl.col("Scores").list.explode().alias("Scores"),
         
                pl.col("Total_Full_Clears").sum(),
                pl.col("Total_Sustains").sum()
                
            ])
        )

        new = self.team_stats.with_columns(pl.col('team_key').alias("Consequent") , pl.col('team_key').alias("Consequent2"))
        self.result = new.explode('team_key')
        result2 = self.result.explode('Consequent')
        self.result3 = result2.filter(pl.col("team_key").replace_strict(char_to_index, default=999) < pl.col("Consequent").replace_strict(char_to_index, default=999))
        new1 = self.result3.with_columns(pl.concat_list("team_key","Consequent").alias("duo"))

        self.d1 = self.result3.group_by(
            ["version", "at_eidolon_level", "up_to_eidolon_level", "node", pl.col('team_key').alias('Antecedent'), "Consequent"]
        ).agg([
            pl.col("Samples").sum(),
            pl.col("Scores").list.explode(),
       
            pl.col("Total_Sustains").sum(),
            pl.col("Total_Full_Clears").sum()
        ])

        self.new2=new1.drop(["archetype_key","team_key","Consequent"])
        self.d2 = self.new2.with_columns(Consequent3 = pl.col("Consequent2").list.set_symmetric_difference(pl.col("duo"))).filter(pl.col("Consequent3").list.len() >=1)
        
        
        self.d25 = self.d2.explode("Consequent3")
        self.d3 = self.d25.with_columns(
            pl.col("duo").list.join(",")
        )
        

        self.d4 = self.d3.group_by(
                    ["version", "at_eidolon_level", "up_to_eidolon_level", "node", pl.col('Consequent3').alias('Antecedent'), pl.col('duo').alias('Consequent')]
                ).agg([
                    pl.col("Samples").sum(),
                    pl.col("Scores").list.explode(),
                
                    pl.col("Total_Sustains").sum(),
                    pl.col("Total_Full_Clears").sum()
                ])
        

        self.d5 = self.result.with_columns(Consequent = pl.col("Consequent").list.set_symmetric_difference(pl.concat_list("team_key"))).filter(pl.col("Consequent").list.len() == 3).with_columns(pl.col("Consequent").list.join(",")).drop(["archetype_key","Scores"]).rename({"team_key":"Antecedent"})
        self.d6 = self.d2.rename({"Consequent3":"Consequent","duo":"Antecedent"}).filter(pl.col("Consequent").list.len() == 2).with_columns(pl.col("Consequent").list.join(","),pl.col("Antecedent").list.join(",")).drop(["Scores"])
        # Swap both the data and column names, keeping any other columns intact
        
        if self.node == "all":
            index_cols = ["version", "at_eidolon_level", "up_to_eidolon_level", "Character"]
            self.char_stats = agg_with_node_all(self.char_stats, index_cols)

            index_cols = ["version", "at_eidolon_level", "up_to_eidolon_level", "team_key", "archetype_key"]
            self.team_stats = agg_with_node_all(self.team_stats, index_cols)

            index_cols = ["version", "at_eidolon_level", "up_to_eidolon_level", "archetype_key"]
            self.archetypes_stats = agg_with_node_all(self.archetypes_stats, index_cols)

            index_cols = ["version", "at_eidolon_level", "up_to_eidolon_level", "Antecedent", "Consequent"]
            self.d1 = agg_with_node_all(self.d1, index_cols)
            
            index_cols = ["version", "at_eidolon_level", "up_to_eidolon_level", "Antecedent", "Consequent"]       
            self.d4 = agg_with_node_all(self.d4, index_cols)

            index_cols = ["version", "at_eidolon_level", "up_to_eidolon_level", "Antecedent", "Consequent", "Consequent2"]
            self.d5 = agg_with_node_all(self.d5, index_cols)
            self.d6 = agg_with_node_all(self.d6, index_cols)

            df = self.lf.with_columns(pl.lit(0, dtype=pl.Int64).alias("node"))
            self.lf = pl.concat([df, self.lf], how="vertical")

        self.total_samples_df = self.lf.group_by(
            "version", "at_eidolon_level", "up_to_eidolon_level", "node"
        ).agg(pl.col("uid").n_unique().alias("version_total_samples")).collect()

    # ------------------------------------------------------------------
    # Combined (cross-node) aggregation
    # ------------------------------------------------------------------
    def _process_combined_data(self, combined, char_cols, cons_cols, dps_names, char_to_index):
        # Determine which node char columns exist in the combined frame
        # Starward: n1_chars, n2_chars, n3_chars  |  Standard: n1_chars, n2_chars
        node_char_cols = [c for c in combined.collect_schema().names() if c.endswith("_chars")]


        # Archetype aggregation — works regardless of 2-node or 3-node
        archetype_exprs = [
            pl.col(c).list.eval(
                pl.element().filter(pl.element().is_in(dps_names) & pl.element().is_not_null())
            ).alias(c.replace("_chars", "_archetype"))
            for c in node_char_cols
        ]
        
        archetype_keys = [c.replace("_chars", "_archetype") for c in node_char_cols]
        
        self.combined_team_stats = (
            combined.group_by(["version", "at_eidolon_level", "up_to_eidolon_level"] + node_char_cols)
            .agg([
                pl.count("uid").alias("Samples"),
                pl.col("total_Scores").alias("Scores"),

                pl.col("is_full_clear").sum().alias("Total_Full_Clears"),
                cs.ends_with("_has_sustain").sum()
                
            ]).with_columns(archetype_exprs)
            .collect()
        )

        

        self.combined_archetypes_stats = (
            self.combined_team_stats.with_columns(archetype_exprs)
            .group_by(["version", "at_eidolon_level", "up_to_eidolon_level"] + archetype_keys)
            .agg([
                pl.col("Samples").sum(),
                pl.col("Scores").list.explode().alias("Scores"),
              
                 pl.col("Total_Full_Clears").sum(),
                cs.ends_with("_has_sustain").sum()
            ])
        )

        # Character pairing — explode all node char columns
        char_pair_base = combined.select(
            ["uid", "version", "at_eidolon_level", "up_to_eidolon_level", "total_Scores"] + node_char_cols
        )
        for col in node_char_cols:
            char_pair_base = char_pair_base.explode(col)

        self.combined_char_stats = (
            char_pair_base
            .group_by(["version", "at_eidolon_level", "up_to_eidolon_level"] + node_char_cols)
            .agg([
                pl.count("uid").alias("Samples"),
                pl.col("total_Scores").alias("Scores")
            ])
            
        )

        self.combined_total_samples_df = combined.group_by(
            "version", "at_eidolon_level", "up_to_eidolon_level"
        ).agg(pl.col("uid").n_unique().alias("combined_version_total_samples")).collect()

        # Store node_char_cols for use in get_combined_* methods
        self._node_char_cols = node_char_cols

    # ------------------------------------------------------------------
    # Cycle distribution plot
    # ------------------------------------------------------------------
    def _plot_cycle_distribution(self, df, round_num, eidolon_col, cumulative, output, title):
        if isinstance(df, pl.LazyFrame):
            df = df.collect()

        df = df.drop_nulls(subset=[round_num])

        if len(df) == 0:
            print("No cycle data available")
            return None

        group_cols = [c for c in ["version", "at_eidolon_level", "up_to_eidolon_level", "node"] if c in df.columns]

        stats_exprs = [
            pl.len().alias("sample_size"),
            pl.col(round_num).mean().alias("mean"),
            pl.col(round_num).median().alias("median"),
            pl.col(round_num).mode().first().alias("mode"),
            pl.col(round_num).std(ddof=1).fill_null(0).alias("std_dev")
        ]

        if group_cols:
            group_stats = df.group_by(group_cols).agg(stats_exprs)
        else:
            group_stats = df.select(stats_exprs)

        agg_cols = [pl.len().alias("Count")]
        for i in range(7):
            agg_cols.append((pl.col(eidolon_col) == i).sum().alias(f"E{i}_Count"))

        main_group_keys = group_cols + [round_num]
        stats_df = df.group_by(main_group_keys).agg(agg_cols).sort(main_group_keys, descending=True)

        if group_cols:
            stats_df = stats_df.join(group_stats, on=group_cols, how="left")
        else:
            stats_df = stats_df.with_columns(group_stats.struct("*"))

        if group_cols:
            stats_df = stats_df.with_columns([
                pl.col("Count").cum_sum().over(group_cols).alias("Cum_Count"),
                (pl.col("Count").cum_sum().over(group_cols) - pl.col("Count")).alias("Strictly_Less")
            ])
        else:
            stats_df = stats_df.with_columns([
                pl.col("Count").cum_sum().alias("Cum_Count"),
                (pl.col("Count").cum_sum() - pl.col("Count")).alias("Strictly_Less")
            ])

        stats_df = stats_df.with_columns(
            (100 - ((pl.col("Strictly_Less") + pl.col("Count")) / pl.col("sample_size") * 100)).round(2).alias("Percentile (%)")
        )

        e_exprs = []
        for i in range(7):
            if cumulative:
                if group_cols:
                    e_exprs.append(
                        ((pl.col(f"E{i}_Count").cum_sum().over(group_cols) / pl.col("Cum_Count")) * 100).round(2).alias(f"E{i} (%)")
                    )
                else:
                    e_exprs.append(
                        ((pl.col(f"E{i}_Count").cum_sum() / pl.col("Cum_Count")) * 100).round(2).alias(f"E{i} (%)")
                    )
            else:
                e_exprs.append(((pl.col(f"E{i}_Count") / pl.col("Count")) * 100).round(2).alias(f"E{i} (%)"))

        select_cols = group_cols + [
            pl.col(round_num).alias("Cycles"), "Count", "Percentile (%)",
            "E0 (%)", "E1 (%)", "E2 (%)", "E3 (%)", "E4 (%)", "E5 (%)", "E6 (%)"
        ]
        final_df = stats_df.with_columns(e_exprs).select(select_cols)

        if output:
            unique_groups = df.select(group_cols).unique().to_dicts() if group_cols else [{}]

            for group in unique_groups:
                filtered_df = df
                filtered_final = final_df
                for col, val in group.items():
                    filtered_df = filtered_df.filter(pl.col(col) == val)
                    filtered_final = filtered_final.filter(pl.col(col) == val)

                if len(filtered_df) == 0:
                    continue

                m_info = group_stats.filter([pl.col(c) == v for c, v in group.items()]).to_dicts()[0] if group_cols else group_stats.to_dicts()[0]

                group_tag = " | ".join([f"{k}: {v}" for k, v in group.items()])
                display_title = f"{title} ({group_tag})" if group_tag else title

                print(f"\n--- {group_tag if group_tag else 'Global Distribution'} ---")
                print(f"Sample Size: {m_info['sample_size']}")
                with pl.Config(tbl_rows=-1):
                    print(filtered_final)

                cycles_list = filtered_df.get_column(round_num).to_list()

                plt.figure(figsize=(12, 6))
                plt.hist(cycles_list, bins='auto', alpha=0.5, color='blue', edgecolor='black', label='Scores Frequency')
                plt.axvline(m_info['mean'], color='orange', linestyle='dashed', linewidth=1, label=f"Mean: {m_info['mean']:.2f}")
                plt.axvline(m_info['median'], color='green', linestyle='dashed', linewidth=1, label=f"Median: {m_info['median']:.2f}")
                plt.axvline(m_info['mode'], color='red', linestyle='dashed', linewidth=1, label=f"Mode: {m_info['mode']:.2f}")
                plt.axvline(m_info['mean'] + m_info['std_dev'], color='purple', linestyle='dashed', linewidth=1, label=f"Std Dev: {m_info['std_dev']:.2f}")
                plt.axvline(m_info['mean'] - m_info['std_dev'], color='purple', linestyle='dashed', linewidth=1)
                plt.title(display_title)
                plt.xlabel('Avg Cycles')
                plt.ylabel('Frequency')
                plt.legend()
                plt.text(m_info['mean'], max(plt.ylim()) * 0.8, f"Sample Size: {m_info['sample_size']}",
                         horizontalalignment='center', fontsize=10, color='black')
                plt.show()

            return

        return final_df

    # ------------------------------------------------------------------
    # Public getters
    # ------------------------------------------------------------------
    def get_team_df(self):
        df = self.team_stats.join(self.total_samples_df, on=["version", "at_eidolon_level", "up_to_eidolon_level", "node"], how="left").with_columns([
            pl.col("team_key").list.join(", ").map_elements(lambda s: f"({s})", return_dtype=pl.String).alias("Team"),
            pl.col("archetype_key").list.join(" + ")
                .map_elements(lambda s: s if s != "" else "Other / No DPS", return_dtype=pl.String)
                .alias("Archetype Core"),
            (pl.col("Samples") / pl.col("version_total_samples") * 100).round(2).alias("Appearance Rate (%)"),
            (pl.col("Total_Sustains") == pl.col("Samples")).alias("Sustain?"),
             (pl.col("Total_Full_Clears")/pl.col("Samples")* 100).round(2).alias("Full_Clear_Rate"),
            *list_stats_exprs("Scores", "Scores"),
        ]).sort(["version", "Samples"], descending=[True, True])

        return df.with_row_index("Rank", offset=1).select([
            "Rank", "version", "at_eidolon_level", "up_to_eidolon_level", "node", "Team","Archetype Core" , "Appearance Rate (%)", "Samples",
            "Min Scores", "25th Percentile Scores", "Median Scores",
            "75th Percentile Scores", "Average Scores", "Std Dev Scores", "Max Scores", "Sustain?","Total_Full_Clears","Full_Clear_Rate","Scores Distributions"
        ])

    def get_archetype_df(self):
        df = self.archetypes_stats.join(self.total_samples_df, on=["version", "at_eidolon_level", "up_to_eidolon_level", "node"], how="left").with_columns([
            pl.col("archetype_key").list.join(" + ")
                .map_elements(lambda s: s if s != "" else "Other / No DPS", return_dtype=pl.String)
                .alias("Archetype Core"),
            (pl.col("Samples") / pl.col("version_total_samples") * 100).round(2).alias("Usage %"),
            (pl.col("Total_Sustains") / pl.col("Samples") * 100).round(2).alias("Sustain_Percentage"),
            (pl.col("Total_Full_Clears")/pl.col("Samples")* 100).round(2).alias("Full_Clear_Rate"),
            *list_stats_exprs("Scores", "Scores", style="short"),
        ]).sort(["version", "Samples"], descending=[True, True])

        return df.with_row_index("Rank", offset=1).select([
            "Rank", "version", "at_eidolon_level", "up_to_eidolon_level", "node", "Archetype Core", "Usage %", "Samples", "Sustain_Percentage",
            pl.col("Total_Sustains").alias("Sustain Samples"), "Full_Clear_Rate", "Total_Full_Clears",
            "Min Scores", "25th %", "Median", "75th %", "Avg Scores", "Max Scores", "Std Dev Scores", "Scores Distributions"
        ])

    def get_char_df(self):
        eidolon_sample_cols = [c for c in self.char_stats.columns if "Samples_Eidolon" in c]

        df = self.char_stats.join(self.total_samples_df, on=["version", "at_eidolon_level", "up_to_eidolon_level", "node"], how="left").with_columns([
            (pl.col("Total_Samples") / pl.col("version_total_samples") * 100).round(3).alias("Appearance Rate (%)"),
            (pl.col("Total_Sustains") / pl.col("Total_Samples") * 100).round(2).alias("Sustain_Percentage"),
            (pl.col("Total_Full_Clears")/pl.col("Total_Samples")* 100).round(2).alias("Full_Clear_Rate"),
            *list_stats_exprs("Total_Scores", "Scores"),
            *[
                ((pl.col(c) / pl.col("Total_Samples")) * 100).round(2).alias(f"{c.replace('Samples_', '')} %")
                for c in eidolon_sample_cols
            ]
        ])

        index_cols = ["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Character","Total_Samples"]
        df = gear_on_chars(index_cols, "Scores", "Scores", df,binning=50)
                
        df = df.sort(["version", "Total_Samples"], descending=[True, True]).with_row_index("Rank", offset=1)
        eidolon_perc_cols = sorted([c for c in df.columns if "Eidolon" in c and "%" in c])

        return df.select([
            "Rank", "version", "at_eidolon_level", "up_to_eidolon_level", "node", "Character", "Appearance Rate (%)",
            pl.col("Total_Samples").alias("Samples"),
            "Min Scores", "25th Percentile Scores", "Median Scores",
            "75th Percentile Scores", "Average Scores", "Std Dev Scores", "Max Scores", "Scores Distributions",
            pl.col("Total_Sustains").alias("Sustain Samples"), "Sustain_Percentage",
            "Total_Full_Clears", "Full_Clear_Rate",
            *eidolon_perc_cols,"Lightcones_right", "Relics_right", "Planar_Set_right"
        ])

    def get_eidolon_performance_df(self):
        
        # 1. Split 'Samples_Eidolon 0' by '_' -> ['Samples', 'Eidolon 0']
        # Then rearrange into 'Eidolon 0 Samples' using single quotes inside the f-string
        eid_samples = [
            pl.col(c).alias(f"{c.split('_')[1]} {c.split('_')[0]}") 
            for c in self.char_stats.columns if "Samples_Eidolon" in c
        ]
        
        Scores_cols = [c for c in self.char_stats.columns if "Scores_Eidolon" in c]
        sustain_cols = [c for c in self.char_stats.columns if "Sustains_Eidolon" in c]

        full_clear_cols = [c for c in self.char_stats.columns if "Full_Clears_Eidolon" in c]
        
        stat_exprs = []
        # 2. Add the renamed sample columns to expressions list
        stat_exprs.extend(eid_samples)
        
        for col in Scores_cols:
            label = col.replace("Scores_", "")
            stat_exprs.append(pl.col(col).list.mean().round(2).alias(f"{label} Avg Scores"))

        for col in sustain_cols:
            label = col.replace("Sustains_", "")
            sample_col = f"Samples_{label}"
            if sample_col in self.char_stats.columns:
                stat_exprs.append((pl.col(col) / pl.col(sample_col) * 100).round(2).alias(f"{label} Sustain %"))
                
        for col in full_clear_cols:
            label = col.replace("Full_Clears_", "")
            sample_col = f"Samples_{label}"
            if sample_col in self.char_stats.columns:
                stat_exprs.append((pl.col(col) / pl.col(sample_col) * 100).round(2).alias(f"{label} Full_Clear %"))

        df = self.char_stats.with_columns(stat_exprs)
        df = df.sort(["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Total_Samples"],
                     descending=[True, True, True, True, True]).with_row_index("Rank", offset=1)

        # 3. Fixed: Changed search from "Samples_Eidolon" to "Samples" since the format changed
        new_stat_cols = sorted([
            c for c in df.columns 
            if ("Samples" in c and "_" not in c) or "Avg Scores" in c or "Sustain %" in c or "Full_Clear %" in c
        ])
        
        # Remove 'Total_Samples' from new_stat_cols if it gets grouped up there, since it's already in header_cols
        if "Total_Samples" in new_stat_cols:
            new_stat_cols.remove("Total_Samples")

        header_cols = ["Rank", "version", 'at_eidolon_level', "up_to_eidolon_level", "node", "Character", "Total_Samples", "Total_Sustains","Total_Full_Clears"]

        pl.Config.set_tbl_cols(-1)
        return df.select(header_cols + new_stat_cols)

    def get_duos_stats(self):
        select_char = self.char_stats.select(["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Character", "Total_Samples","Total_Sustains","Total_Full_Clears" , pl.col("Total_Scores").list.sum()]).lazy()

        char_freq = (
        select_char
        .join(self.total_samples_df.lazy(), on=["version", "at_eidolon_level", "up_to_eidolon_level", "node"], how="left")
        .select([
            "version", "at_eidolon_level", "up_to_eidolon_level", "node", "Character",
            (pl.col("Total_Samples") / pl.col("version_total_samples")).alias("char_support")
        ])
        )

        rules = (
        self.d1.lazy()
        .join(char_freq, left_on=["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Antecedent"],
                right_on=["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Character"], how="left")
        .rename({"char_support": "support_A"})
        .join(char_freq, left_on=["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Consequent"],
                right_on=["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Character"], how="left")
        .rename({"char_support": "support_C"})
        .join(self.total_samples_df.lazy(), on=["version", "at_eidolon_level", "up_to_eidolon_level", "node"], how="left")
        )
        df_copy = rules.with_columns(*list_stats_exprs("Scores", "Scores")).drop(["Scores"])
        df_copy1 = df_copy.with_columns(
        Consequent=pl.col("Antecedent"),
        support_C = pl.col("support_A"),
        Antecedent=pl.col("Consequent"),
        support_A = pl.col("support_C")
        )
        rules = pl.concat([df_copy,df_copy1], how = "diagonal")

        return rules.join(select_char.rename({"Total_Samples": "Samples","Total_Scores":"Average_Scores_Without_Consequent"}), left_on=["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Antecedent"],
        right_on=["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Character"], how="left").with_columns(
        Samples_right =(pl.col('Samples_right') - pl.col('Samples')),
        Total_Sustains_right = (pl.col("Total_Sustains_right") - pl.col("Total_Sustains")),
        Total_Full_Clears_right = (pl.col("Total_Full_Clears_right") - pl.col("Total_Full_Clears")),
        Average_Scores_Without_Consequent = ((pl.col("Average_Scores_Without_Consequent") -pl.col("Samples")*pl.col("Average Scores"))/(pl.col('Samples_right') - pl.col('Samples'))).round(2)).with_columns([
        (pl.col("Samples") / pl.col("version_total_samples")).alias("support"),
        ]).with_columns([
        (pl.col("support") / pl.col("support_A")).alias("confidence"),
        ]).with_columns([
        (pl.col("confidence") / pl.col("support_C")).alias("lift"),
        (pl.col("support") - (pl.col("support_A") * pl.col("support_C"))).alias("leverage"),
        ((1 - pl.col("support_C")) / (1 - pl.col("confidence") + 1e-7)).alias("conviction"),
        (
            (pl.col("support") - pl.col("support_A") * pl.col("support_C")) /
            pl.max_horizontal(
                pl.col("support") * (1 - pl.col("support_A")),
                pl.col("support_A") * (pl.col("support_C") - pl.col("support")),
                1e-7
            )
        ).alias("zhang"),
        (
            pl.when(pl.col("confidence") >= pl.col("support_C"))
            .then((pl.col("confidence") - pl.col("support_C")) / pl.max_horizontal(1 - pl.col("support_C"), 1e-7))
            .otherwise((pl.col("confidence") - pl.col("support_C")) / pl.max_horizontal(pl.col("support_C"), 1e-7))            ).alias("certainty"),
        (
            pl.col("support") / (pl.col("support_A") + pl.col("support_C") - pl.col("support") + 1e-7)
        ).alias("jaccard"),

        ]).select([
        "version", "at_eidolon_level", "up_to_eidolon_level", "node", "Antecedent", "Consequent", "Samples",
        appearance_rate_expr("Samples", "version_total_samples"),
        pl.col("confidence").round(3).alias("Confidence"),
        pl.col("lift").round(3).alias("Lift"),
        pl.col("leverage").round(4).alias("Leverage"),
        pl.col("conviction").round(3).alias("Conviction"),
        pl.col("zhang").round(3).alias("Zhang"),
        pl.col("certainty").round(3).alias("Certainty"),
        pl.col("jaccard").round(3).alias("Jaccard"),
        pl.col("Total_Sustains"),
        sustain_pct_expr("Total_Sustains", "Samples"),
        pl.col("Total_Full_Clears"),
        full_clear_rate_expr("Total_Full_Clears", "Samples"),
        cs.ends_with("Scores","Distributions"),
        pl.col("Samples_right").alias("Samples_Without_Consequent"),
        pl.col("Average_Scores_Without_Consequent"),
        pl.col("Total_Sustains_right").alias("Sustains_Without_Consequent"),
        sustain_pct_expr("Total_Sustains_right","Samples_right","Sustain_Percentage_Without_Consequent"),
        pl.col("Total_Full_Clears_right").alias("Total_Full_Clears_Without_Consequent"),
        full_clear_rate_expr("Total_Full_Clears_right", "Samples_right","Full_Clear_Rate_Without_Consequent"),
        ]).collect()


    def get_trios_stats(self):
            char_freq = (
                self.char_stats.select(["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Character", "Total_Samples"]).lazy()
                
            )
            duo_freq = (
                self.d1.select(["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Antecedent", "Consequent", pl.col("Samples").alias("Total_Samples")]).with_columns(pl.concat_list("Antecedent", "Consequent").alias("Character")).with_columns(
            pl.col("Character").list.join(",")
        ).lazy()
                
            )

            supports = pl.concat([char_freq, duo_freq], how="diagonal").join(self.total_samples_df.lazy(), on=["version", "at_eidolon_level", "up_to_eidolon_level", "node"], how="left").select([
                                "version", "at_eidolon_level", "up_to_eidolon_level", "node", "Character",
                                (pl.col("Total_Samples") / pl.col("version_total_samples")).alias("char_support")
                            ])
            rules = (
                self.d4.lazy()
                .join(supports, left_on=["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Antecedent"],
                      right_on=["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Character"], how="left")
                .rename({"char_support": "support_A"})
                .join(supports, left_on=["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Consequent"],
                      right_on=["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Character"], how="left")
                .rename({"char_support": "support_C"})
                
                .join(self.total_samples_df.lazy(), on=["version", "at_eidolon_level", "up_to_eidolon_level", "node"], how="left")
            )
            
            df_copy = rules.with_columns(*list_stats_exprs("Scores", "Scores")).drop(["Scores"])
            df_copy1 = df_copy.with_columns(
                        Consequent=pl.col("Antecedent"),
                        support_C = pl.col("support_A"),
                        Antecedent=pl.col("Consequent"),
                        support_A = pl.col("support_C")
                    )
            rules = pl.concat([df_copy,df_copy1], how = "diagonal")
                      
            return rules.with_columns([
                (pl.col("Samples") / pl.col("version_total_samples")).alias("support"),
            ]).with_columns([
                (pl.col("support") / pl.col("support_A")).alias("confidence"),
            ]).with_columns([
                (pl.col("confidence") / pl.col("support_C")).alias("lift"),
                (pl.col("support") - (pl.col("support_A") * pl.col("support_C"))).alias("leverage"),
                ((1 - pl.col("support_C")) / (1 - pl.col("confidence") + 1e-7)).alias("conviction"),
                (
                    (pl.col("support") - pl.col("support_A") * pl.col("support_C")) /
                    pl.max_horizontal(
                        pl.col("support") * (1 - pl.col("support_A")),
                        pl.col("support_A") * (pl.col("support_C") - pl.col("support")),
                        1e-7
                    )
                ).alias("zhang"),
                (
                    pl.when(pl.col("confidence") >= pl.col("support_C"))
                    .then((pl.col("confidence") - pl.col("support_C")) / pl.max_horizontal(1 - pl.col("support_C"), 1e-7))
                    .otherwise((pl.col("confidence") - pl.col("support_C")) / pl.max_horizontal(pl.col("support_C"), 1e-7))            ).alias("certainty"),
                (
                    pl.col("support") / (pl.col("support_A") + pl.col("support_C") - pl.col("support") + 1e-7)
                ).alias("jaccard"),
            ]).select([
                "version", "at_eidolon_level", "up_to_eidolon_level", "node", "Antecedent", "Consequent", "Samples",
                appearance_rate_expr("Samples", "version_total_samples"),
                pl.col("confidence").round(3).alias("Confidence"),
                pl.col("lift").round(3).alias("Lift"),
                pl.col("leverage").round(4).alias("Leverage"),
                pl.col("conviction").round(3).alias("Conviction"),
                pl.col("zhang").round(3).alias("Zhang"),
                pl.col("certainty").round(3).alias("Certainty"),
                pl.col("jaccard").round(3).alias("Jaccard"),
                pl.col("Total_Sustains"),
                sustain_pct_expr("Total_Sustains", "Samples"),
                pl.col("Total_Full_Clears"),
                full_clear_rate_expr("Total_Full_Clears", "Samples"),
                cs.contains("Scores")
            ]).collect()
            
    def get_quos_stats(self):
            char_freq = (
            self.char_stats.select(["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Character", "Total_Samples"]).lazy()
            )

            duo_freq = (
            self.d1.select(["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Antecedent", "Consequent", pl.col("Samples").alias("Total_Samples")]).with_columns(pl.concat_list("Antecedent", "Consequent").alias("Character")).with_columns(
            pl.col("Character").list.join(",")
            ).join(self.total_samples_df, on=["version", "at_eidolon_level", "up_to_eidolon_level", "node"], how="left").select([
                            "version", "at_eidolon_level", "up_to_eidolon_level", "node", "Character",
                            (pl.col("Total_Samples") / pl.col("version_total_samples")).alias("char_support")
                        ]).lazy()
            )
            trio_freq = (
            self.d4.select(["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Antecedent", "Consequent", pl.col("Samples").alias("Total_Samples")]).with_columns(pl.concat_list("Antecedent", "Consequent").alias("Character") ).with_columns(
            pl.col("Character").list.join(",")
                        ).lazy()
            )


            supports = pl.concat([char_freq,trio_freq], how="diagonal").join(self.total_samples_df.lazy(), on=["version", "at_eidolon_level", "up_to_eidolon_level", "node"], how="left").select([
                            "version", "at_eidolon_level", "up_to_eidolon_level", "node", "Character",
                            (pl.col("Total_Samples") / pl.col("version_total_samples")).alias("char_support")
                        ])
                        
            rules1 = (
            self.d5.lazy()
            .join(supports, left_on=["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Antecedent"],
                    right_on=["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Character"], how="left")
            .rename({"char_support": "support_A"})
            .join(supports, left_on=["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Consequent"],
                    right_on=["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Character"], how="left")
            .rename({"char_support": "support_C"})

            .join(self.total_samples_df.lazy(), on=["version", "at_eidolon_level", "up_to_eidolon_level", "node"], how="left")
            )
            rules2 = (
            self.d6.lazy()
            .join(duo_freq, left_on=["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Antecedent"],
                    right_on=["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Character"], how="left")
            .rename({"char_support": "support_A"})
            .join(duo_freq, left_on=["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Consequent"],
                    right_on=["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Character"], how="left")
            .rename({"char_support": "support_C"})

            .join(self.total_samples_df.lazy(), on=["version", "at_eidolon_level", "up_to_eidolon_level", "node"], how="left")
            )
            
            scores = self.team_stats.select(["version", "at_eidolon_level", "up_to_eidolon_level", "node","team_key","Scores"]).with_columns([*list_stats_exprs("Scores", "Scores")]).lazy()
            df_copy = rules1.join(scores, left_on =["version", "at_eidolon_level", "up_to_eidolon_level", "node","Consequent2"], right_on=["version", "at_eidolon_level", "up_to_eidolon_level", "node","team_key"],how= "left").drop(["Consequent2","Scores"])
            df_copy05 = rules2.join(scores, left_on =["version", "at_eidolon_level", "up_to_eidolon_level", "node","Consequent2"], right_on=["version", "at_eidolon_level", "up_to_eidolon_level", "node","team_key"],how= "left").drop(["Consequent2","Scores"])
            df_copy1 = df_copy.with_columns(
                        Consequent=pl.col("Antecedent"),
                        support_C = pl.col("support_A"),
                        Antecedent=pl.col("Consequent"),
                        support_A = pl.col("support_C")
                    )
            rules = pl.concat([df_copy,df_copy05,df_copy1], how = "diagonal")
                                  
                        
            return rules.with_columns([
                (pl.col("Samples") / pl.col("version_total_samples")).alias("support"),
            ]).with_columns([
                (pl.col("support") / pl.col("support_A")).alias("confidence"),
            ]).with_columns([
                (pl.col("confidence") / pl.col("support_C")).alias("lift"),
                (pl.col("support") - (pl.col("support_A") * pl.col("support_C"))).alias("leverage"),
                ((1 - pl.col("support_C")) / (1 - pl.col("confidence") + 1e-7)).alias("conviction"),
                (
                    (pl.col("support") - pl.col("support_A") * pl.col("support_C")) /
                    pl.max_horizontal(
                        pl.col("support") * (1 - pl.col("support_A")),
                        pl.col("support_A") * (pl.col("support_C") - pl.col("support")),
                        1e-7
                    )
                ).alias("zhang"),
                (
                    pl.when(pl.col("confidence") >= pl.col("support_C"))
                    .then((pl.col("confidence") - pl.col("support_C")) / pl.max_horizontal(1 - pl.col("support_C"), 1e-7))
                    .otherwise((pl.col("confidence") - pl.col("support_C")) / pl.max_horizontal(pl.col("support_C"), 1e-7))            ).alias("certainty"),
                (
                    pl.col("support") / (pl.col("support_A") + pl.col("support_C") - pl.col("support") + 1e-7)
                ).alias("jaccard"),
          
            ]).select([
                "version", "at_eidolon_level", "up_to_eidolon_level", "node", "Antecedent", "Consequent", "Samples",
                appearance_rate_expr("Samples", "version_total_samples"),
                pl.col("confidence").round(3).alias("Confidence"),
                pl.col("lift").round(3).alias("Lift"),
                pl.col("leverage").round(4).alias("Leverage"),
                pl.col("conviction").round(3).alias("Conviction"),
                pl.col("zhang").round(3).alias("Zhang"),
                pl.col("certainty").round(3).alias("Certainty"),
                pl.col("jaccard").round(3).alias("Jaccard"),
                pl.col("Total_Sustains"),
                sustain_pct_expr("Total_Sustains", "Samples"),
                pl.col("Total_Full_Clears"),
                full_clear_rate_expr("Total_Full_Clears", "Samples"),
                cs.contains("Scores")
            ]).collect()
                      
    def get_combined_team_df(self):
        node_char_cols = self._node_char_cols
        archetype_cols = [c.replace("_chars", "_archetype") for c in node_char_cols]
        archetype_label_cols = [f"Core Node {i+1}" for i in range(len(node_char_cols))]
        sustain_cols = [f"n{i+1}_has_sustain" for i in range(len(node_char_cols)) ]
        df = self.combined_team_stats.join(
            self.combined_total_samples_df, on=["version", "at_eidolon_level", "up_to_eidolon_level"], how="left"
        ).with_columns([
            *[
                pl.col(c).list.join(", ").map_elements(lambda s: f"({s})", return_dtype=pl.String)
                .alias(f"Team Node {i+1}")
                for i, c in enumerate(node_char_cols)
            ],
            *[
                pl.col(c).list.join(" + ")
                .map_elements(lambda s: f"[{s}]" if s != "" else "[Other]", return_dtype=pl.String)
                .alias(archetype_label_cols[i])
                for i, c in enumerate(archetype_cols)
            ],
            *[
                (pl.col(c) == pl.col("Samples"))
                for c in sustain_cols
            ],
            
            (pl.col("Samples") / pl.col("combined_version_total_samples") * 100).round(2).alias("Appearance Rate (%)"),
            pl.col("Total_Full_Clears"),
            (pl.col("Total_Full_Clears")/pl.col("Samples")* 100).round(2).alias("Full_Clear_Rate"),
            
            *list_stats_exprs("Scores", "Scores"),
        ]).sort(["version", "at_eidolon_level", "up_to_eidolon_level", "Samples"], descending=[True, False, False, True])

        team_label_cols = [f"Team Node {i+1}" for i in range(len(node_char_cols))]
        return df.with_row_index("Rank", offset=1).select([
            "Rank", "version", "at_eidolon_level", "up_to_eidolon_level",
            *team_label_cols,
             *archetype_label_cols,
            *sustain_cols,
            "Total_Full_Clears", "Full_Clear_Rate",
            "Appearance Rate (%)", "Samples",
            "Min Scores", "25th Percentile Scores", "Median Scores",
            "75th Percentile Scores", "Average Scores", "Std Dev Scores", "Max Scores", "Scores Distributions"
        ])

    def get_combined_archetype_df(self):
        node_char_cols = self._node_char_cols
        archetype_cols = [c.replace("_chars", "_archetype") for c in node_char_cols]
        archetype_label_cols = [f"Core Node {i+1}" for i in range(len(node_char_cols))]
        
        sustain_cols = [f"n{i+1}_has_sustain" for i in range(len(node_char_cols)) ]
        sustain_label_cols = [f"n{i+1}_Sustain_Percentage" for i in range(len(node_char_cols))]

        df = self.combined_archetypes_stats.join(
            self.combined_total_samples_df, on=["version", "at_eidolon_level", "up_to_eidolon_level"], how="left"
        ).with_columns([
            *[
                pl.col(c).list.join(" + ")
                .map_elements(lambda s: f"[{s}]" if s != "" else "[Other]", return_dtype=pl.String)
                .alias(archetype_label_cols[i])
                for i, c in enumerate(archetype_cols)
            ],
            *[
                (pl.col(c) /pl.col("Samples")* 100).round(2).alias(sustain_label_cols[i])
                for i, c in enumerate(sustain_cols)
            ],
            (pl.col("Samples") / pl.col("combined_version_total_samples") * 100).round(2).alias("Appearance Rate (%)"),
            pl.col("Total_Full_Clears"),
            (pl.col("Total_Full_Clears")/pl.col("Samples")* 100).round(2).alias("Full_Clear_Rate"),
            
            *list_stats_exprs("Scores", "Scores"),
        ]).sort(["version", "at_eidolon_level", "up_to_eidolon_level", "Samples"], descending=[True, False, False, True])

        return df.with_row_index("Rank", offset=1).select([
            "Rank", "version", "at_eidolon_level", "up_to_eidolon_level",
            *archetype_label_cols,
            *sustain_cols,
             *sustain_label_cols,
            "Appearance Rate (%)", "Samples","Total_Full_Clears", "Full_Clear_Rate",
            "Min Scores", "25th Percentile Scores", "Median Scores",
            "75th Percentile Scores", "Average Scores", "Std Dev Scores", "Max Scores", "Scores Distributions"
        ])

    def get_combined_char_df(self):
        node_char_cols = self._node_char_cols
        char_label_cols = [f"Character Node {i+1}" for i in range(len(node_char_cols))]

        df = self.combined_char_stats.join(
            self.combined_total_samples_df, on=["version", "at_eidolon_level", "up_to_eidolon_level"], how="left"
        ).with_columns([
            *[pl.col(node_char_cols[i]).alias(char_label_cols[i]) for i in range(len(node_char_cols))],
            (pl.col("Samples") / pl.col("combined_version_total_samples") * 100).round(2).alias("Appearance Rate (%)"),
            *list_stats_exprs("Scores", "Scores"),
        ]).sort(["version", "at_eidolon_level", "up_to_eidolon_level", "Samples"], descending=[True, False, False, True])

        return df.with_row_index("Rank", offset=1).select([
            "Rank", "version", "at_eidolon_level", "up_to_eidolon_level",
            *char_label_cols,
            "Samples", "Appearance Rate (%)",
            "Min Scores", "25th Percentile Scores", "Median Scores",
            "75th Percentile Scores", "Average Scores", "Std Dev Scores", "Max Scores", "Scores Distributions"
        ])

    def display_top_gear(self):
        df = self.char_stats
        eidolon_levels = sorted(list(set([c.split('_')[-1] for c in df.columns if "Eidolon" in c])))
        results = []

        for level in eidolon_levels:
            for gear_type in ["Lightcones", "Relics", "Planar_Set"]:
                col_name = f"{gear_type}_{level}"
                if col_name not in df.columns:
                    continue

                temp = (
                    df.select(["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Character", col_name])
                    .explode(col_name)
                    .drop_nulls(col_name)
                    .with_columns([
                        pl.col(col_name).struct.field("name").alias("Gear_Name"),
                        pl.col(col_name).struct.field("count").alias("Usage"),
                        pl.col(col_name).struct.field("Scores").alias("_Scores_list"),
                        pl.col(col_name).struct.field("Total_Sustains"),
                        pl.col(col_name).struct.field("Total_Full_Clears"),
                    ])
                    .filter(pl.col("Gear_Name") != "Info_not_found")
                )

                if temp.is_empty():
                    continue

                processed = (
                    temp.with_columns([
                        pl.col("Usage").sum().over(["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Character"]).alias("_total_filtered_usage")
                    ])
                    .with_columns([
                        appearance_rate_expr("Usage", "_total_filtered_usage",name = "Usage_Rate"),
                        sustain_pct_expr("Total_Sustains", "Usage"),
                        full_clear_rate_expr("Total_Full_Clears", "Usage"),
                        *gear_stats_exprs("_Scores_list", "Scores"),
                    ])
                )

                full_list = processed.with_columns([
                    pl.lit(level).alias("Eidolon"),
                    pl.lit(gear_type).alias("Category")
                ])

                results.append(full_list.select([
                    "version", "at_eidolon_level", "up_to_eidolon_level", "node", "Character", "Eidolon", "Category", "Gear_Name",
                    "Usage", "Usage_Rate",pl.col("Total_Sustains"),'Sustain_Percentage',pl.col("Total_Full_Clears"), "Full_Clear_Rate", "Avg_Scores", "25th Percentile Scores",
                    "Median_Scores", "75th Percentile Scores", "Min_Scores",
                    "Max_Scores", "Std_Scores", "Scores Distributions"
                ]))

        if not results:
            return pl.DataFrame()

        return (
            pl.concat(results)
            .sort(
                by=["version", "at_eidolon_level", "up_to_eidolon_level", "node", "Character", "Eidolon", pl.col("Category").str.slice(0, 1), "Usage"],
                descending=[True, False, False, True, False, False, False, True]
            )
        )

    def display_single_char_full(self, char_name):
        full_df = self.display_top_gear()
        char_data = full_df.filter(pl.col("Character") == char_name)
        if char_data.is_empty():
            return f"Character '{char_name}' not found or has no valid gear data."
        return char_data.drop("Character")

    def plot_statistics_all(self, cumulative=False, output=True):
        title = f"Avg Scores Frequency for all for version {self.version}, Node {self.node}, up to {self.by_ed} Eidolon"
        return self._plot_cycle_distribution(
            df=self.lf,
            round_num="round_num",
            eidolon_col="max_eidolon",
            cumulative=cumulative,
            output=output,
            title=title
        )

    def plot_statistics_all_combined(self, cumulative=False, output=True):
        title = f"Combined Avg Scores Frequency for version {self.version}, up to {self.by_ed} Eidolon"
        return self._plot_cycle_distribution(
            df=self.combined,
            round_num="total_Scores",
            eidolon_col="combined_max_ed",
            cumulative=cumulative,
            output=output,
            title=title
        )
