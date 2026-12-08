# Spark Tuning Results

Fill this table after running `python -m tuning.benchmarks` (inside the Spark container) on the skewed 10–20M row dataset.

| Experiment | Baseline | Optimized | Speedup | Notes |
|---|---|---|---|---|
| Broadcast vs sort-merge join | TBD | TBD | TBD | `explain()` saved under `tuning/plans/` |
| EORS skew: salting vs AQE skew join | TBD | TBD | TBD | Hero brands Roadster / HRX / H&M |
| Shuffle partitions 200 vs tuned + AQE coalesce | TBD | TBD | TBD | |
| Return MERGE full scan vs partition prune | TBD | TBD | TBD | `MERGE_PRUNE_DAYS` aligned with generator |
| Small files vs OPTIMIZE ZORDER(style_id) + VACUUM | TBD | TBD | TBD | Measured on gold brand/style queries |

## How to reproduce
```bash
docker compose --profile spark run --rm spark python3 -m tuning.benchmarks
```
