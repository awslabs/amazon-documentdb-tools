"""Tests for --source onp (v2.7.0): member host map, process CPU from
serverStatus extra_info, and the onp report inputs.

Run from the metrics-collector directory:  python -m pytest tests/
"""
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import metrics_collector as mc  # noqa: E402

POD = "db-shard0-data-0.db-headless.ns.svc.cluster.local"


def test_host_map_inline_and_file(tmp_path):
    m = mc._parse_member_host_map(f"{POD}:27017=127.0.0.1:27018, other=192.0.2.5")
    assert m == {f"{POD}:27017": "127.0.0.1:27018", "other": "192.0.2.5"}
    f = tmp_path / "map.json"
    f.write_text(json.dumps({POD: "127.0.0.1"}))
    assert mc._parse_member_host_map(f"@{f}") == {POD: "127.0.0.1"}
    assert mc._parse_member_host_map(None) == {}


@pytest.mark.parametrize("bad", ["nohostsep", "a=", "=b"])
def test_host_map_rejects_bad_entries(bad):
    with pytest.raises(ValueError):
        mc._parse_member_host_map(bad)


def test_map_member_address_exact_host_and_passthrough():
    m = {f"{POD}:27017": "127.0.0.1:27018", "other": "192.0.2.5", "third": "localhost:1"}
    assert mc._map_member_address(f"{POD}:27017", m) == "127.0.0.1:27018"
    assert mc._map_member_address("other:27019", m) == "192.0.2.5:27019"   # bare host keeps the port
    assert mc._map_member_address("third:27017", m) == "localhost:1"      # host -> host:port wins
    assert mc._map_member_address("unmapped:27017", m) == "unmapped:27017"
    assert mc._map_member_address("x:1", {}) == "x:1"


def _snap(ts, user, system, ops=0):
    return {"ts": ts, "uptime": 1, "opcounters": {"insert": ops, "query": 0, "update": 0,
                                                    "delete": 0, "getmore": 0, "command": 0},
            "network": {}, "connections": {"current": 3},
            "wt_cache": {}, "mem": {"resident_mb": 100, "virtual_mb": 200},
            "cpu_time_us": {"user": user, "system": system}}


def test_process_cpu_time_us_reads_extra_info():
    assert mc._process_cpu_time_us({"extra_info": {"user_time_us": 5, "system_time_us": 7}}) == \
        {"user": 5, "system": 7}
    assert mc._process_cpu_time_us({"extra_info": {"note": "fields vary by platform"}}) is None
    assert mc._process_cpu_time_us({}) is None


def test_process_cpu_cores_is_cpu_time_over_wall_time():
    a = _snap("2026-11-30T00:00:00+00:00", 0, 0)
    b = _snap("2026-11-30T00:01:00+00:00", 90_000_000, 30_000_000)   # 120 s CPU in 60 s
    assert mc._process_cpu_cores(a, b) == 2.0
    # restart (counters go back) and missing counters give no figure
    assert mc._process_cpu_cores(b, a) is None
    assert mc._process_cpu_cores(dict(a, cpu_time_us=None), b) is None


def test_server_measurements_emit_cores_metric():
    snaps = [_snap("2026-11-30T00:00:00+00:00", 0, 0, 0),
             _snap("2026-11-30T00:01:00+00:00", 30_000_000, 0, 600)]
    deltas = [{"insert_per_sec": 10.0, "query_per_sec": 0, "update_per_sec": 0,
               "delete_per_sec": 0, "getmore_per_sec": 0}]
    names = {m["name"]: m for m in mc._ec2_server_measurements(snaps, deltas, None)}
    assert names[mc._PROCESS_CPU_CORES_METRIC]["dataPoints"][0]["value"] == 0.5


def test_onp_report_inputs_have_no_cloudwatch_and_onp_provenance():
    snaps = [_snap("2026-11-30T00:00:00+00:00", 0, 0),
             _snap("2026-11-30T00:01:00+00:00", 60_000_000, 0)]
    sampling = {"sampled_from": "127.0.0.1:27017", "snapshots": snaps, "deltas": [{}],
                "members": [{"address": f"{POD}:27017", "type": "SHARD_PRIMARY",
                             "snapshots": snaps, "deltas": [{}]}]}
    ctx = {"source": "onp", "topology": "sharded", "hostnames": [], "private_ips": [], "instances": []}
    unsampled = [{"address": "db-shard1-data-0:27017", "type": "SHARD_MEMBER", "error": "timeout"}]
    all_metrics, procs, extra = mc._ec2_build_report_inputs("c1", ctx, {}, sampling, None, unsampled)
    assert extra["source"] == "onp"
    assert "Disk I/O" in extra["metric_sources"]
    assert extra["unsampled_members"][0]["address"] == "db-shard1-data-0:27017"
    assert all("cloudwatch" not in v["batches"] for v in all_metrics.values())
    assert [p["typeName"] for p in procs] == ["SHARD_MONGOS", "SHARD_PRIMARY", "SHARD_MEMBER"]
    assert procs[1]["hostname"] == POD


def test_onp_cluster_profile_from_hostinfo():
    ctx = {"topology": "sharded", "version": (7, 0, 21),
           "host_info": {"a:1": {"num_cores": 4, "mem_limit_mb": 3072}, "b:1": {"num_cores": 4}}}
    p = mc._onp_cluster_profile(ctx)
    assert p["cluster_type"] == "SHARDED"
    assert p["instance_size"] == ("host 4 cores, mongod memory limit 3072 MB "
                                  "(hostInfo; a container CPU limit is not visible)")
    assert p["mongodb_version"] == "7.0.21"
    assert p["source"] == "onp_hostinfo"


def test_member_host_map_needs_source_onp(monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["mc", "--source", "ec2", "--uri", "mongodb://x", "--cluster", "c",
                                      "--member-host-map", "a=b"])
    with pytest.raises(SystemExit) as e:
        mc.main()
    assert e.value.code == 2
    assert "--source onp only" in capsys.readouterr().err


def test_cache_stamp_uses_members_when_main_client_is_mongos(tmp_path):
    (tmp_path / "collstats.json").write_text(json.dumps({"collections": []}))
    def sn(ts, b, cfg=1_000_000_000):
        return {"ts": ts, "wt_cache": {"bytes_currently_in_cache": b, "maximum_bytes_configured": cfg}}
    sampling = {"samples": 1, "delta_interval_seconds": 60,
                "snapshots": [sn("t0", 0, 0), sn("t1", 0, 0)],          # mongos: no cache
                "members": [{"address": "s0:27017", "type": "SHARD_PRIMARY",
                             "snapshots": [sn("t0", 100_000_000), sn("t1", 170_000_000)]},
                            {"address": "s1:27017", "type": "SHARD_PRIMARY",
                             "snapshots": [sn("t0", 120_000_000), sn("t1", 190_000_000)]}]}
    assert mc._ec2_stamp_sampled_cache(tmp_path, sampling, "127.0.0.1:27017") == 0.19
    src = json.loads((tmp_path / "collstats.json").read_text())["cache_sampled_gb_source"]
    assert src["per_node"]["s0:27017"]["gb"] == 0.17
    assert src["nodes"] == 2 and src["readings"] == 2
    assert src["sampled_from"].startswith("per-member")


def test_observed_window_reports_seconds_for_short_spans():
    m = {"n": {"batches": {"x": [{"dataPoints": [
        {"timestamp": "2026-11-30T17:45:40Z", "value": 1},
        {"timestamp": "2026-11-30T17:48:46Z", "value": 1}]}]}}}
    ow = mc._observed_window(m, "PT1M")
    assert ow["days"] == 0.0 and ow["seconds"] == 186 + 60
