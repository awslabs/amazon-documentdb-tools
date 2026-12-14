import sys
from argparse import Namespace
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import metrics_collector as mc  # noqa: E402


def _args(**kw):
    base = {"all": False, "granularity": None, "period": None}
    base.update(kw)
    return mc._apply_atlas_window_defaults(Namespace(**base))


def _series(name, values):
    return {"name": name, "dataPoints": [{"timestamp": f"t{i}", "value": v} for i, v in enumerate(values)]}


def test_plain_run_is_the_sizing_run():
    a = _args()
    assert a.all is True and a.granularity == "PT1H"


def test_all_alias_unchanged():
    a = _args(all=True)
    assert a.all is True and a.granularity == "PT1H"


def test_granularity_only_keeps_custom_window():
    a = _args(granularity="PT1M")
    assert a.all is False and a.granularity == "PT1M" and a.period is None
    assert mc.GRANULARITY_RETENTION["PT1M"][1] == "P2D"


def test_period_only_uses_pt1h():
    a = _args(period="P7D")
    assert a.all is False and a.granularity == "PT1H" and a.period == "P7D"


def test_parser_defaults():
    src = Path(mc.__file__).read_text()
    assert 'parser.add_argument("--granularity", default=None' in src


def test_retention_matches_atlas():
    assert mc.GRANULARITY_MAX_DAYS["PT1M"] == 2
    assert mc.GRANULARITY_MAX_DAYS["PT5M"] == 2
    assert mc.GRANULARITY_MAX_DAYS["PT1H"] == 63
    assert mc.GRANULARITY_MAX_DAYS["PT10S"] * 24 == 8
    assert "P1D" not in mc.GRANULARITY_MAX_DAYS
    for gran, max_days in mc.GRANULARITY_MAX_DAYS.items():
        assert mc._period_days(mc.GRANULARITY_RETENTION[gran][1]) <= max_days


def test_find_metric_takes_peaks_from_max_twin():
    batches = {"cpu": [_series("PROCESS_CPU_USER", [10, 20, 30]), _series("MAX_PROCESS_CPU_USER", [40, 50, 90])]}
    s = mc.find_metric(batches, "PROCESS_CPU_USER", 95)
    assert s["avg"] == 20 and s["max"] == 90 and s["p95"] == mc.percentile([40, 50, 90], 95) and s["samples"] == 3


def test_find_metric_without_twin_unchanged():
    batches = {"ops": [_series("OPCOUNTER_INSERT", [1, 2, 3])]}
    s = mc.find_metric(batches, "OPCOUNTER_INSERT", 95)
    assert s["avg"] == 2 and s["max"] == 3 and s["p95"] == mc.percentile([1, 2, 3], 95)


def test_peak_twins_exclude_free_memory():
    assert "SYSTEM_MEMORY_FREE" not in mc.PEAK_TWIN_METRICS
    process = {m for m in mc.PEAK_TWIN_METRICS if not m.startswith("DISK_")}
    assert process <= {m for batch in mc.PROCESS_METRIC_BATCHES.values() for m in batch}


def test_find_metric_ignores_twin_outside_the_set():
    batches = {"disk": [_series("DISK_PARTITION_SPACE_FREE", [5, 6, 7]), _series("MAX_DISK_PARTITION_SPACE_FREE", [9, 9, 9])]}
    s = mc.find_metric(batches, "DISK_PARTITION_SPACE_FREE", 95)
    assert s["max"] == 7


def test_find_metric_takes_disk_iops_peaks():
    batches = {"disk_partition": [_series("DISK_PARTITION_IOPS_WRITE", [1, 1, 1]), _series("MAX_DISK_PARTITION_IOPS_WRITE", [3, 4, 8])]}
    s = mc.find_metric(batches, "DISK_PARTITION_IOPS_WRITE", 95)
    assert s["avg"] == 1 and s["max"] == 8
