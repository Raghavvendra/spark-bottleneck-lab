# Spark Bottleneck Lab

I tested six Spark workloads on a four-core local setup. The biggest improvement came from changing one setting. A grouped aggregation fell from **7.02 s to 1.19 s** when I reduced the shuffle partition count from 3,000 to 8.

The [baseline stage](results/scenarios/over_partitioned.md) explains why. Its 3,000 tasks had a median duration of 6 ms. The analyzer attributed 70% of their combined task time to scheduling, deserialization and result serialization. With eight tasks, that stage took 0.10 s instead of 5.73 s. Both versions returned the same aggregate checksum.

## Inspect the evidence

Run this from the repository root with Python 3.12. The saved logs need only the standard library.

```bash
python3 -m bottleneck_lab.cli results/eventlogs/over_partitioned__bad.log.gz
python3 -m bottleneck_lab.cli results/eventlogs/over_partitioned__tuned.log.gz
```

Compare Stage 5 in the two reports. The CLI includes warm-up jobs. The benchmark timer starts after warm-up, so use the [recorded timings](results/summary.json) for the speedup calculation.

## Measured results

Each time is the median of three runs in separate JVMs. The ratio divides the baseline median by the variant median using the unrounded values. A ratio below 1 means the change took longer.

| Workload | Baseline | Change | Median after | Ratio |
|---|---:|---|---:|---:|
| [Shuffle partitions](results/scenarios/over_partitioned.md) | 7.02 s | 3,000 → 8 | 1.19 s | **5.92×** |
| Shuffle partitions | 7.02 s | Adaptive query execution (AQE) with coalescing | 1.35 s | 5.18× |
| [Small files](results/scenarios/small_files.md) | 3.06 s | Compact 1,500 Parquet files into 6 | 1.14 s | 2.68× |
| [Python UDF](results/scenarios/python_udf.md) | 2.26 s | Native Spark expressions | 1.30 s | 1.73× |
| Python UDF | 2.26 s | pandas UDF | 2.82 s | 0.80× |
| [Dimension join](results/scenarios/join_strategy.md) | 2.87 s | Broadcast the dimension | 1.96 s | 1.47× |
| [Skewed join](results/scenarios/skew_join.md) | 6.46 s | AQE skew handling | 4.87 s | 1.33× |
| Skewed join | 6.46 s | Sample keys and add salt | 7.07 s | 0.91× |
| [Sort with spill](results/scenarios/spill.md) | 6.28 s | 2 → 24 partitions | 4.89 s | 1.28× |

![Measured speedup by workload and variant](results/figures/summary.png)

## What changed my approach

- **Salting removed the skew warning and still ran slower.** The timed workload includes sampling, key selection and replication. I did not measure those costs separately.
- **A faster read has an upfront cost.** Compaction took 2.85 s and saved about 1.91 s per query. At these medians, the second read recovered the cost.
- **The sort needs a different correctness check.** Five workloads compare aggregate output checksums. The spill workload discards the sorted rows and checks the input count and sum. Its timing shows how the workload changed. It leaves ordering unverified.

I measured these workloads on Spark 3.5.3 with Java 17 and Python 3.12 in Ubuntu on WSL2. The synthetic fact table has six million rows. Some queries read a subset. I would measure again on a distributed cluster before choosing partition counts or estimating network costs.

[Measurement method and reproduction](docs/PLAYBOOK.md) · [Diagnostic rules](bottleneck_lab/diagnose.py) · [Tests](tests/test_diagnose.py)
