"""Tests for Atlas Stream Processing detection.

Run from the metrics-collector directory:  python -m pytest tests/
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import metrics_collector as mc  # noqa: E402

ICEBERG_PIPELINE = [
    {"$source": {"connectionName": "atlas", "db": "shop", "coll": "orders"}},
    {"$replaceRoot": {"newRoot": "$fullDocument"}},
    {"$iceberg": {"connectionName": "s3", "databaseName": "lake", "tableName": "orders",
                  "mode": "cdc", "catalog": {"type": "glue", "connectionName": "glue"}}},
]


class _FakeClient:
    """Answers get_status from a {path: (status, body)} map."""

    def __init__(self, routes):
        self.routes = routes
        self.calls = []

    def get_status(self, path, params=None, api_version=None):
        self.calls.append((path, api_version))
        return self.routes.get(path, (404, None))


def test_scan_finds_iceberg_with_mode_and_catalog():
    hits = mc._sp_scan_pipeline(ICEBERG_PIPELINE)
    assert hits == [{"stage": "$iceberg", "mode": "cdc", "catalog": "glue"}]


def test_scan_defaults_iceberg_mode_to_cdc():
    hits = mc._sp_scan_pipeline([{"$iceberg": {"tableName": "t"}}])
    assert hits[0]["mode"] == "cdc" and hits[0]["catalog"] is None


def test_scan_finds_nested_and_other_sinks():
    pipe = [{"$facet": {"a": [{"$merge": {"into": {"coll": "x"}}}]}},
            {"$emit": {"connectionName": "kafka", "topic": "t"}}]
    stages = sorted(h["stage"] for h in mc._sp_scan_pipeline(pipe))
    assert stages == ["$emit", "$merge"]


def test_scan_ignores_source_only_pipeline():
    assert mc._sp_scan_pipeline([{"$source": {"connectionName": "c"}}, {"$match": {}}]) == []


def test_collect_counts_iceberg_processors(tmp_path):
    client = _FakeClient({
        "/streams": (200, {"results": [{"name": "ws1", "streamConfig": {"tier": "SP10"},
                                        "dataProcessRegion": {"region": "VIRGINIA_USA"}}]}),
        "/streams/ws1/processors": (200, {"results": [
            {"name": "p1", "state": "STARTED", "pipeline": ICEBERG_PIPELINE},
            {"name": "p2", "state": "STOPPED", "pipeline": [{"$source": {}}]}]}),
    })
    sp = mc.collect_stream_processing(client, tmp_path)
    assert sp["workspace_count"] == 1 and sp["processors_readable"] is True
    assert sp["iceberg_processors"] == 1
    assert sp["sink_stage_counts"] == {"$iceberg": 1}
    assert client.calls[1] == ("/streams/ws1/processors", mc.SP_PROCESSORS_API_VERSION)
    on_disk = json.loads((tmp_path / "stream_processing.json").read_text())
    assert on_disk == sp


def test_permission_denied_is_not_reported_as_zero(tmp_path):
    client = _FakeClient({
        "/streams": (200, {"results": [{"name": "ws1"}]}),
        "/streams/ws1/processors": (403, {"error": 403}),
    })
    sp = mc.collect_stream_processing(client, tmp_path)
    assert sp["processors_readable"] is False
    ws = sp["workspaces"][0]
    assert ws["processors"] is None
    assert "Stream Processing Manager" in ws["processors_unreadable"]


def test_unreadable_workspace_list_returns_none(tmp_path):
    client = _FakeClient({"/streams": (401, None)})
    assert mc.collect_stream_processing(client, tmp_path) is None
    assert not (tmp_path / "stream_processing.json").exists()


def test_no_workspaces(tmp_path):
    sp = mc.collect_stream_processing(_FakeClient({"/streams": (200, {"results": []})}), tmp_path)
    assert sp["workspace_count"] == 0 and sp["iceberg_processors"] == 0


def _render_md(tmp_path, sp):
    report = {"cluster": "c1", "processes": [], "collection_inventory": [], "sizing_hints": {},
              "stream_processing": sp}
    md = tmp_path / "s.md"
    mc._generate_sizing_summary_md(report, md, 95)
    return md.read_text()


def test_summary_md_states_unchecked_processors(tmp_path):
    sp = mc._sp_summarize([{"name": "ws1"}], {"ws1": "HTTP 403: no"})
    text = _render_md(tmp_path, sp)
    assert "## Atlas Stream Processing" in text and "**not checked**" in text


def test_summary_md_counts_iceberg(tmp_path):
    sp = mc._sp_summarize([{"name": "ws1"}], {"ws1": [{"name": "p1", "pipeline": ICEBERG_PIPELINE}]})
    text = _render_md(tmp_path, sp)
    assert "(`$iceberg`): 1" in text


def test_summary_md_omits_section_without_workspaces(tmp_path):
    assert "Atlas Stream Processing" not in _render_md(tmp_path, mc._sp_summarize([], {}))
