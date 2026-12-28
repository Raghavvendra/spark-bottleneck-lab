# Measuring a Spark change

I start with a slow stage, check which tasks account for its duration, then change one execution strategy and measure the same workload again. The [saved results](../results/summary.json) contain six baselines and nine alternatives.

## Recalculate the ratios

Run this from the repository root. Each variant has three elapsed times and the checksum from the run with the median time. The [runner](../bottleneck_lab/run_lab.py) keeps one compressed event log per variant.

```bash
python3 - <<'PY'
import json
from pathlib import Path
from statistics import median

results = json.loads(Path("results/summary.json").read_text())
for name, case in results["scenarios"].items():
    variants = case["variants"]
    base = variants["bad"]
    for variant, entry in variants.items():
        times = entry["walls"]
        assert len(times) == 3 and median(times) == entry["median_wall"]
        if variant == "bad":
            continue
        ratio = median(base["walls"]) / median(times)
        assert ratio == case["comparisons"][variant]["speedup_measured"]
        same = entry["checksum"] == base["checksum"]
        print(name, variant, f"{ratio:.2f}x", "checksum match", same)
PY
```

All nine comparisons have matching recorded checksums. For five workloads the checksum covers sorted tuples of collected aggregate results. It cannot establish that every intermediate row matched. In [run_spill](../bottleneck_lab/scenarios.py), Spark writes the sort to a no-op sink. The subsequent count and sum come from the input DataFrame and run inside the timer. A stronger test would verify the output multiset and check ordering within each partition in a separate validation run.

## Three clocks in one report

The [partition experiment](../results/scenarios/over_partitioned.md) illustrates why the elapsed times differ.

| Measurement | Baseline | What it includes |
|---|---:|---|
| CLI job window | 8.9 s | First job submission through last completion, including warm-up |
| Report job window | 6.9 s | First through last completed job admitted by the workload time filter |
| Benchmark median | 7.02 s | Python timer around the scenario, including driver work and checksum calculation |

The [diagnoser](../bottleneck_lab/diagnose.py) uses stage dependencies and durations to estimate a critical path. It splits summed task time into CPU, garbage collection, shuffle fetch wait, per-task overhead and residual wait. Concurrent tasks overlap, so 17.66 task-seconds of overhead in Stage 5 can fit inside 5.73 seconds of elapsed time. Residual wait alone cannot identify its cause.

## Reading the findings

- **Partition count.** Stage 5 ran 3,000 tasks on four slots. Eight partitions worked well for this small aggregation. AQE coalescing also brought the median down to 1.35 s.
- **Small files.** Setup recorded 2.846 s to compact the files. The median query saved 3.0555 − 1.1411 ≈ 1.91 s. Two similar reads would save more than the one-time rewrite cost, assuming the files stay unchanged.
- **Skew.** The AQE event log contains a skewed shuffle read. The experiment uses a 1 MiB skew threshold and a 2 MiB advisory partition size. The salted variant samples 2% of the facts, selects five frequent keys and uses 16 salt buckets. Both variants retained a spill finding.
- **Spill.** The generated report's opening description says the sort is off the critical path. Its stage table places both stages 4 and 5 on that path. Stage 4 took 3.01 s and stage 5 took 2.60 s. With 24 partitions, the sort fell to 1.27 s while stage 4 still took 2.96 s. The longer upstream stage limited the total improvement.
- **Python UDF.** Native expressions were the fastest of the three implementations. The pandas UDF was slower than the scalar UDF on this particular calculation. I did not isolate Arrow conversion costs.
- **Broadcast.** I disabled automatic broadcasting and compared the baseline with an explicit broadcast hint. The dimension has 50,000 rows. Its memory footprint matters before applying the same choice elsewhere.

The expected finding appeared in all six baseline reports. I designed both the workloads and the rules, so this is a regression check. The [comparison code](../bottleneck_lab/compare.py) assigns verdicts from checksum agreement and measured speedup. It tracks remaining findings separately. A faster result can still have a spill warning.

## Why I stopped using projected speedups

An earlier experiment replayed task durations from a one-core run through a four-slot scheduler. My original notes recorded the following comparison. The repository includes the four-core logs. The one-core inputs to that projection are unavailable here.

| Skewed join | Measured on four cores | Projected for four slots |
|---|---:|---:|
| Baseline | 6.46 s | 4.02 s |
| Salted | 7.07 s | 3.33 s |
| AQE | 4.87 s | 1.95 s |

The model predicted that salting would help. The four-core measurements reversed that ranking. The generated reports still include exploratory projections, which I exclude from the speedup table.

## A separate orders query

The [Python UDF](../examples/orders_job_udf.py) and [native expression](../examples/orders_job_native.py) examples group three million orders by city, customer segment and amount tier. Their saved job windows were 3.7 s and 2.8 s respectively. Each was run once. I treat this as a check that the analyzer found the UDF in a different query. Stage dependencies can appear disconnected across adaptive jobs, so check the executed plan before relying on the reported critical path.

```bash
python3 -m bottleneck_lab.cli results/eventlogs/orders_job__udf.log
python3 -m bottleneck_lab.cli results/eventlogs/orders_job__native.log
```

The examples use machine-specific event log and output paths and overwrite their Parquet destinations. Adjust the paths before running those scripts directly.

## Reproduce the workloads

I used Ubuntu on WSL2 with four local Spark threads, about 7 GB of RAM available to WSL2, Java 17, Python 3.12 and the [listed dependencies](../requirements.txt). The example below creates a fresh output directory outside the repository so the runner cannot combine earlier scenario reports with this run.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install setuptools -r requirements.txt
python -m pytest -q
java -version
lab_dir=$(mktemp -d) &&
python -m bottleneck_lab.scenarios setup --data "$lab_dir/data" --scale 1 &&
python -m bottleneck_lab.run_lab --data "$lab_dir/data" --results "$lab_dir/results" --cores 4 --reps 3
```

Each repetition starts a separate JVM, reads a small dimension for warm-up, then times the scenario. The original full runs varied by up to 11% in elapsed time according to my notes. Use the raw samples to judge how much a small difference matters on another machine.

For a single workload, add `--only over_partitioned` to the runner command. Use a fresh results path for each configuration. The [convenience script](../run_all.sh) instead reuses an existing data directory and writes into the repository's `results/` directory.
