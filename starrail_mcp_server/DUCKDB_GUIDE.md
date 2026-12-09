# Honkai: Star Rail Statistics — DuckDB Guide for Future AI Agents

Read this file BEFORE querying the database. Several concepts in this
database look obvious and are wrong. Every rule below was learned the hard
way (Dec 8, 2026) by querying the v36 file and getting plausible-but-wrong
answers first.

## The file

- `honkai_star_rail_stats_polars_v36.duckdb` — 6.94 GB, 113 tables,
  113,716,536 rows total. Latest version is **4.6.4**.
- Source: Hugging Face dataset `caiicar293/Honkai-starrail-statistics`.
- Open read-only: `duckdb.connect(path, read_only=True)`.
- MOC covers 42 versions, 1.0.3 to 4.6.4, and 94 distinct characters.

## Rule 1 — Node 0 is the combined total. Never average nodes 0–3.

In every per-node table (`character_stats`, `moc_stats_teams`,
`moc_stats_duos`, `moc_stats_trios`, `moc_stats_quos`, the `*_by_cost_*`
tables, and the gear tables), `node` takes values 0, 1, 2, 3.

- **`node = 0` is the combined total for the whole floor/stage.**
- `node = 1, 2, 3` are its three sub-nodes.
- Verified Dec 8, 2026: for all 2,338 character/version combos in
  `character_stats` (MOC modes) and all 2,152 teams in `moc_stats_teams`,
  `Samples(node 0) = Samples(node 1) + Samples(node 2) + Samples(node 3)`
  exactly, and the same holds for `Total_Full_Clears`.

Consequences:

- To get the usage rate for a character/team/duo, **filter `node = 0`**.
  Do NOT sum or average across nodes 0–3 — that double-counts node 0
  (the total plus its parts) and roughly halves the true rate.
- `Appearance_Rate_pct` at `node = 0` is the share of all clears of that
  floor in that version. At nodes 1–3 it is the share within that sub-node
  only, so sub-node rates are not comparable to node-0 rates.

## Rule 2 — Modes and floors

`character_stats` (and the per-mode `*_stats_*` tables) use these modes:

| mode | floor | versions |
|---|---|---|
| `MOC_LEGACY` | 10 | 1.0.3–1.5.2 (14 versions) |
| `MOC_LATE_LEGACY` | 12 | 1.6.1–2.1.4 (6 versions) |
| `MOC` | 12 | 2.2.2–4.6.4 (22 versions) |
| `APOC` | 4 | 2.3.1–4.6.4 (21 versions) |
| `PURE_FICTION` | 4 | 2.3.2–4.6.4 (21 versions) |
| `PURE_FICTION_LEGACY` | 4 | 1.6.2–2.1.3 (5 versions) |
| `ANOMALY` | 0–5 | 3.6.3–4.6.4 (10 versions) |

"All MOC versions" means `mode IN ('MOC', 'MOC_LEGACY', 'MOC_LATE_LEGACY')`
— 42 versions. Filtering only `mode = 'MOC'` silently drops everything
before 2.2.2. The by-cost tables (`moc_by_cost_*`) use `mode = 'MOC_COST'`,
floor 12, and only the 22 `MOC` versions.

## Rule 3 — Eidolon levels: ranges, not columns

`at_eidolon_level` and `up_to_eidolon_level` define an **inclusive range**
of eidolon levels, not a single level.

- Exact single levels exist only for **E0, E1, E2, and E6**:
  `(0,0)`, `(1,1)`, `(2,2)`, `(6,6)`.
- There are NO exact rows for E3, E4, or E5. They only appear inside
  ranges such as `(0,6)`, `(0,2)`, `(1,6)`.
- `(0,6)` = all eidolons pooled. That is the row to use for "overall
  usage rate of this character".
- The other rows are ranges, e.g. `(0,2)` = E0–E2 pooled, `(2,6)` = E2–E6.

## Rule 4 — Meta-summary eidolon rows are conditional rates, not shares

`character_meta_summary` (and `character_recent_meta_summary`,
`by_cost_character_meta_summary`, etc.) have one row per
`(Game_Mode, Character, at_eidolon_level, up_to_eidolon_level)`.

- The `(0,6)` row is the overall trend row: `Appearance_Rate_pct_List`
  and `Samples_List` are aligned, in order, with `Versions_Used`
  (newest first). Use this for "trend of X over versions".
- The eidolon-split rows `(0,0)`, `(1,1)`, `(2,2)`, `(6,6)` are rates
  **within that eidolon slice**, not shares of all clears. Proof: at
  2.2.2, Acheron E0 = 45.22%, E1 = 32.93%, E2 = 64.52%, E6 = 57.55% —
  they sum to far over 100%. Never sum them, and never read one as
  "x% of players run E2 Acheron".
- The meta-summary lists are **node 0 only**. Verified Dec 8, 2026: the
  4.6.4 entries match `character_stats` at `node = 0` exactly
  (Acheron 7.156%, Firefly 27.303%).

## Rule 5 — For true per-eidolon shares, use the by-cost tables

`moc_by_cost_chars_by_eidolon` (and the APOC / Pure Fiction / Anomaly
equivalents) has a `Character_Eidolon` column with exact values
`Acheron(E0)` … `Acheron(E6)` — all seven levels, including E3/E4/E5.

- `Appearance_Rate_pct` there IS a share of all clears of that node,
  so E0–E6 shares sum to the character's total usage.
- Filter `mode = 'MOC_COST'`, `floor = 12`, `node = 0` (see Rule 1).
- Domain facts that fall out of this table (MOC, 4.6.4): E2 is the
  dominant eidolon for both Acheron and Firefly (62% of Firefly usage
  is E2); E1/E3/E4/E5 are each under ~1%; E6 is small (~1%) but never
  disappears.

## Rule 6 — What the numbers mean

- `Samples` = number of recorded clears (team/character/duo appearances)
  in that version/node/eidolon slice. Always report it alongside a rate:
  a 100% full-clear rate on 1 sample is noise.
- `Appearance_Rate_pct` = share of clears in that node/version using
  this character/team/duo. Denominator is clears, not players who own
  the character.
- `Full_Clear_Rate_pct` / `Sustain_Percentage` = share of those samples
  that fully cleared / sustained (3-starred).
- `Average_Score` / `Median_Score`: in MOC this is **cycles (lower is
  better)** — typical floor-12 average is ~7–8. In Pure Fiction and
  Apocalyptic Shadow it is **points (higher is better)** — Pure Fiction
  4.6.4 median is 40,000, the score cap, so over half of PF runs hit max.
  Do not compare scores across modes.
- MOC cycles are a **stage total, not per-node**: the Battle Chronicle /
  MocData API returns only a stage total, and `round_num` is the same
  total duplicated on node 1 and node 2 rows. `total_cycles = n1_cycles`
  is intentional. Never add node 1 + node 2 cycles — that double-counts.
  (This was audit finding B1, withdrawn Dec 7, 2026.)
- `Samples_Without_Consequent = 0` in the duos tables is intentional:
  it is the without-consequent baseline, and NaN averages there are
  correct when Confidence = 100%. The only real defect is that
  `Average_Cycles_Without_Consequent` can be ±Inf instead of NaN,
  because its numerator uses the rounded average. (Audit finding B4,
  Dec 8, 2026.)

## Rule 7 — Table families

- `*_stats_teams` / `*_stats_duos` / `*_stats_trios` / `*_stats_quos`:
  per-version, per-node, per-eidolon-range aggregates. Teams = 4 chars,
  duos = 2, trios = 3, quos = 4-char association rules (antecedent/
  consequent, Lift, Confidence, etc.).
- `character_stats`: per-character aggregates, plus nested
  `Lightcones_right` / `Relics_right` / `Planar_Set_right` structs and
  `Eidolon_0_pct_pct` … `Eidolon_6_pct_pct` (the eidolon distribution
  *among users of that character*).
- `*_stats_archetypes`, `*_stats_distributions*`: archetype-level rollups.
- `*_stats_eidolon_performance`, `*_stats_gear_usage`: eidolon and
  gear breakdowns.
- `*_meta_summary`, `*_recent_meta_summary`, `*_rolling_meta_summary`:
  cross-version rollups. Lists are aligned with `Versions_Used`
  (newest first) and are node-0 only (Rule 4). `Weighted_Avg_Appearance`
  is sample-weighted; `Simple_Avg_Appearance` is a plain mean across
  versions — they differ a lot, say which one you used.
- `*_by_cost_*`: cost-tiered versions of the above. `mode` is
  `MOC_COST` / `APOC_COST` etc., not `MOC`.
- `duos_raw_network_centrality`, `network_centrality*`: graph metrics
  over duo pairings.

## Rule 8 — Versions are snapshots, not every patch

The per-version tables only contain the versions listed in Rule 2
(e.g. 22 `MOC` versions, not every patch). A gap in the trend is usually
a missing snapshot, not a zero. `character_meta_summary.Versions_Used`
tells you exactly which versions a row covers.

## Correct example queries

Most-used character per MOC version (node 0, all eidolons pooled):

```sql
SELECT version, Character, Appearance_Rate_pct, Samples
FROM character_stats
WHERE mode IN ('MOC','MOC_LEGACY','MOC_LATE_LEGACY')
  AND at_eidolon_level = 0 AND up_to_eidolon_level = 6
  AND node = 0
-- then rank by Appearance_Rate_pct within each version
```

Trend of one character over versions (the meta-summary way):

```sql
SELECT Versions_Used, Appearance_Rate_pct_List, Samples_List
FROM character_meta_summary
WHERE Game_Mode = 'MOC' AND Character = 'Firefly'
  AND at_eidolon_level = 0 AND up_to_eidolon_level = 6;
-- unzip the three lists in order; they are newest-first, node 0 only
```

Usage by exact eidolon level (the by-cost way):

```sql
SELECT Character_Eidolon, Appearance_Rate_pct, Samples
FROM moc_by_cost_chars_by_eidolon
WHERE mode = 'MOC_COST' AND floor = 12 AND node = 0
  AND version = '4.6.4'
  AND Character_Eidolon LIKE 'Firefly(E%';
```

## Common mistakes (all made at least once)

1. Averaging or summing across nodes 0–3. Use node 0 only.
2. Reading meta-summary eidolon rows as shares of all clears.
3. Expecting exact E3/E4/E5 rows in `character_stats` — they do not exist.
4. Filtering only `mode = 'MOC'` and claiming it covers all of MOC history.
5. Adding node 1 + node 2 MOC cycles.
6. Comparing MOC scores (cycles, lower better) with PF/APOC scores
   (points, higher better).
7. Reporting a rate without its `Samples`.
