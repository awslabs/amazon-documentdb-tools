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
    # nothing readable: counts are unknown, never zero
    assert sp["iceberg_processors"] is None and sp["change_stream_sources"] is None


def test_partly_readable_keeps_counts(tmp_path):
    sp = mc._sp_summarize([{"name": "a"}, {"name": "b"}],
                          {"a": [{"name": "p1", "pipeline": ICEBERG_PIPELINE}], "b": "HTTP 401: no"})
    assert sp["processors_readable"] is False and sp["iceberg_processors"] == 1


def test_unreadable_workspace_list_is_not_checked_not_none(tmp_path):
    client = _FakeClient({"/streams": (401, None)})
    sp = mc.collect_stream_processing(client, tmp_path)
    assert sp["checked"] is False and "HTTP 401" in sp["reason"]
    assert sp["workspace_count"] is None  # unknown, never 0
    assert json.loads((tmp_path / "stream_processing.json").read_text()) == sp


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


def test_summary_md_states_zero_workspaces(tmp_path):
    text = _render_md(tmp_path, mc._sp_summarize([], {}))
    assert "## Atlas Stream Processing" in text and "0 workspaces" in text


def test_summary_md_states_not_checked(tmp_path):
    text = _render_md(tmp_path, mc._sp_not_checked("HTTP 403: workspace list not readable"))
    assert "**Not checked** (HTTP 403" in text


class _PagingClient:
    """Serves /streams in pages of SP_PAGE_SIZE; fail_page makes that page return 500."""

    def __init__(self, total, fail_page=None):
        self.total, self.fail_page, self.calls = total, fail_page, []

    def get_status(self, path, params=None, api_version=None):
        self.calls.append((path, dict(params or {})))
        if path != "/streams":
            return 200, {"results": [], "totalCount": 0}
        page = (params or {}).get("pageNum", 1)
        if page == self.fail_page:
            return 500, None
        size = mc.SP_PAGE_SIZE
        names = [f"ws{i}" for i in range(self.total)][(page - 1) * size: page * size]
        return 200, {"results": [{"name": n} for n in names], "totalCount": self.total}


def test_workspace_list_pages_past_the_first_100(tmp_path):
    client = _PagingClient(total=mc.SP_PAGE_SIZE + 7)
    sp = mc.collect_stream_processing(client, tmp_path)
    assert sp["workspace_count"] == mc.SP_PAGE_SIZE + 7 and sp["truncated"] is False
    assert [c[1]["pageNum"] for c in client.calls if c[0] == "/streams"] == [1, 2]


def test_failed_later_page_marks_truncated(tmp_path):
    sp = mc.collect_stream_processing(_PagingClient(total=mc.SP_PAGE_SIZE + 7, fail_page=2), tmp_path)
    assert sp["truncated"] is True and sp["workspace_count"] == mc.SP_PAGE_SIZE
    assert "lower bound" in _render_md(tmp_path, sp)


def test_workspace_name_is_url_encoded(tmp_path):
    client = _FakeClient({"/streams": (200, {"results": [{"name": "my ws/1"}]})})
    mc.collect_stream_processing(client, tmp_path)
    paths = [c[0] for c in client.calls]
    assert "/streams/my%20ws%2F1/processors" in paths and "/streams/my%20ws%2F1/connections" in paths


def test_sources_get_connection_type_and_cluster(tmp_path):
    client = _FakeClient({
        "/streams": (200, {"results": [{"name": "ws1"}]}),
        "/streams/ws1/processors": (200, {"results": [{"name": "p1", "state": "STARTED", "pipeline": ICEBERG_PIPELINE}]}),
        "/streams/ws1/connections": (200, {"results": [{"name": "atlas", "type": "Cluster", "clusterName": "prod-1"},
                                                       {"name": "s3", "type": "S3"}]}),
    })
    sp = mc.collect_stream_processing(client, tmp_path)
    src = sp["workspaces"][0]["processors"][0]["sources"]
    assert src == [{"connection": "atlas", "db": "shop", "coll": "orders", "type": "Cluster", "cluster": "prod-1"}]
    assert sp["change_stream_sources"] == 1 and sp["source_type_counts"] == {"Cluster": 1}
    text = _render_md(tmp_path, sp)
    assert "Cluster x1" in text and "change streams: 1" in text


def test_unreadable_connections_keep_sources_untyped(tmp_path):
    client = _FakeClient({
        "/streams": (200, {"results": [{"name": "ws1"}]}),
        "/streams/ws1/processors": (200, {"results": [{"name": "p1", "pipeline": ICEBERG_PIPELINE}]}),
        "/streams/ws1/connections": (403, None),
    })
    sp = mc.collect_stream_processing(client, tmp_path)
    ws = sp["workspaces"][0]
    assert "connections not checked" in ws["connections_unreadable"]
    assert ws["processors"][0]["sources"][0]["type"] is None
    assert sp["source_type_counts"] == {"unknown": 1} and sp["change_stream_sources"] == 0
