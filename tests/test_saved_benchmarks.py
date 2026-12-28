"""Check the published four-core measurements without launching a Spark session."""

import json
import math
from pathlib import Path
from statistics import median

import pytest

from bottleneck_lab.diagnose import diagnose
from bottleneck_lab.eventlog import parse_event_log


RESULTS = Path(__file__).resolve().parents[1] / "results"
SUMMARY = json.loads((RESULTS / "summary.json").read_text(encoding="utf-8"))
CASES = SUMMARY["scenarios"]

# Explicit cases keep a missing benchmark from silently reducing test coverage.
EXPECTED = {
    "over_partitioned": ("tiny_tasks", ("tuned", "aqe")),
    "small_files": ("small_files", ("compacted",)),
    "python_udf": ("python_udf", ("native", "pandas_udf")),
    "join_strategy": ("broadcast_candidate", ("broadcast",)),
    "skew_join": ("skew", ("aqe", "salting")),
    "spill": ("spill", ("more_partitions",)),
}


def measured_time(entry):
    times = entry["walls"]
    assert len(times) == SUMMARY["meta"]["reps"] == 3
    assert all(math.isfinite(t) and t > 0 for t in times)
    assert median(times) == pytest.approx(entry["median_wall"], rel=1e-9)
    return median(times)


@pytest.mark.parametrize("scenario", EXPECTED)
def test_baseline_diagnosis(scenario):
    case = CASES[scenario]
    report = RESULTS / "scenarios" / f"{scenario}.json"
    assert json.loads(report.read_text(encoding="utf-8")) == case

    finding, variants = EXPECTED[scenario]
    assert set(case["variants"]) == {"bad", *variants}
    assert set(case["comparisons"]) == set(variants)
    assert finding in case["detected_on_bad"]
    assert case["diagnoser_hit"] is True

    # Full logs include warm-up jobs. Check the injected cause independently
    # of any additional findings outside the benchmark's timing window.
    log = parse_event_log(str(RESULTS / "eventlogs" / f"{scenario}__bad.log.gz"))
    assert log.app_name == f"{scenario}:bad"
    assert log.observed_slots == SUMMARY["meta"]["cores"] == 4
    assert finding in {item.kind for item in diagnose(log).findings}


@pytest.mark.parametrize(
    "scenario,variant",
    [(name, v) for name, (_, variants) in EXPECTED.items() for v in variants],
)
def test_saved_comparison(scenario, variant):
    case = CASES[scenario]
    base = case["variants"]["bad"]
    candidate = case["variants"][variant]
    comparison = case["comparisons"][variant]
    before, after = measured_time(base), measured_time(candidate)
    assert comparison["wall_before_s"] == pytest.approx(before, rel=1e-9)
    assert comparison["wall_after_s"] == pytest.approx(after, rel=1e-9)
    assert comparison["speedup_measured"] == pytest.approx(before / after, rel=1e-9)

    # The spill checksum covers input count and sum only, so it cannot test ordering.
    assert base["checksum"] and base["checksum"] == candidate["checksum"]
    assert comparison["result_identical"] is True
    log = parse_event_log(str(RESULTS / "eventlogs" / f"{scenario}__{variant}.log.gz"))
    assert log.app_name == f"{scenario}:{variant}"
    assert log.observed_slots == SUMMARY["meta"]["cores"]
    assert log.stages
