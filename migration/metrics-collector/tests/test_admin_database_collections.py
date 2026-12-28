"""An application may keep collections in `admin` (readWriteAnyDatabase grants
readWrite on every database except local and config). Every place that skips
databases must read `admin`, skip only its system.* collections, and still skip
local and config. Index compat is the exception: index-tool skips admin, so the
report names the admin collections as not checked (issue #267).

Run from the metrics-collector directory:  python -m pytest tests/
"""
import csv
import json
import sys
from pathlib import Path

import pymongo
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import metrics_collector as mc  # noqa: E402

COLLECTIONS = {
    "admin": ["orders", "system.users", "system.version"],
    "app": ["users"],
    "local": ["oplog.rs", "startup_log"],
    "config": ["settings", "system.sessions"],
}
COLL_STATS = {
    "admin.orders": {"count": 3000, "size": 1000000, "storageSize": 500000, "avgObjSize": 333,
                     "nindexes": 2, "totalIndexSize": 8192},
    "admin.system.users": {"count": 2, "size": 4000, "storageSize": 4000, "avgObjSize": 2000,
                           "nindexes": 1, "totalIndexSize": 4096},
    "app.users": {"count": 10, "size": 1000, "storageSize": 2000, "avgObjSize": 100,
                  "nindexes": 1, "totalIndexSize": 4096},
}


class FakeDB:
    def __init__(self, client, name):
        self.client, self.name = client, name

    def list_collection_names(self, filter=None):
        return list(COLLECTIONS.get(self.name, []))

    def command(self, name, *args, **kwargs):
        self.client.commands.append((self.name, name))
        if name == "collStats":
            return dict(COLL_STATS[f"{self.name}.{args[0]}"])
        if name == "dbStats":
            sizes = [COLL_STATS.get(f"{self.name}.{c}", {}) for c in COLLECTIONS[self.name]]
            return {"dataSize": sum(s.get("size", 0) for s in sizes),
                    "storageSize": sum(s.get("storageSize", 0) for s in sizes),
                    "indexSize": sum(s.get("totalIndexSize", 0) for s in sizes)}
        if name == "profile":
            return {"was": 0, "slowms": 100}
        if name == "listDatabases":
            skip = kwargs.get("filter", {}).get("name", {}).get("$nin", [])
            return {"databases": [{"name": n} for n in COLLECTIONS if n not in skip]}
        if name == "serverStatus":
            return {"uptime": 1000}
        return {"ok": 1}

    def __getitem__(self, coll):
        return FakeColl(self, coll)


class FakeColl:
    def __init__(self, db, name):
        self.db, self.name = db, name

    def aggregate(self, *a, **k):
        self.db.client.aggregated.append(f"{self.db.name}.{self.name}")
        return []

    def __getattr__(self, attr):
        raise AttributeError(attr)


class FakeClient:
    def __init__(self, *a, **k):
        self.commands = []
        self.aggregated = []
        self._dbs = {n: FakeDB(self, n) for n in COLLECTIONS}
        self.admin = self._dbs["admin"]

    def list_database_names(self):
        return list(COLLECTIONS)

    def __getitem__(self, name):
        return self._dbs[name]

    def close(self):
        pass


@pytest.fixture
def client():
    return FakeClient()


def test_discover_user_namespaces_reads_admin_without_system_collections(client):
    assert mc._discover_user_namespaces(client) == ["admin.orders", "app.users"]


@pytest.mark.parametrize("ns,expected", [
    ("admin.orders", True), ("app.users", True), ("admin.system.users", False),
    ("local.oplog.rs", False), ("config.settings", False)])
def test_is_user_namespace(ns, expected):
    # The Atlas ranked-namespaces filter (atlas path, collStats/namespaces)
    assert mc._is_user_namespace(ns) is expected


def test_collstats_single_node_keeps_admin_collection(client, monkeypatch):
    monkeypatch.setattr(mc.time, "sleep", lambda s: None)
    coll_metrics, _, _ = mc._collect_collstats_single_node(client, [])
    assert sorted(e["namespace"] for e in coll_metrics) == ["admin.orders", "app.users"]


def test_collstats_mongos_discovery_keeps_admin_collection(client, monkeypatch, tmp_path):
    monkeypatch.setattr(mc.time, "sleep", lambda s: None)
    monkeypatch.setattr(mc, "_discover_shard_primaries", lambda c: [])
    mc._collect_collstats_via_mongos_sharded(client, [], tmp_path, "c")
    assert sorted(set(client.aggregated)) == ["admin.orders", "app.users"]


def test_ec2_db_totals_counts_admin_user_collections_only(client):
    assert mc._ec2_db_totals(client) == {
        "data_size": 1000000 + 1000, "storage_size": 500000 + 2000,
        "index_size": 8192 + 4096}


def test_ec2_db_totals_survives_failed_admin_collstats(client, monkeypatch):
    original = client.admin.command

    def failing(name, *args, **kwargs):
        if name == "collStats" and args and args[0] == "orders":
            raise pymongo.errors.OperationFailure("collStats failed")
        return original(name, *args, **kwargs)

    monkeypatch.setattr(client.admin, "command", failing)
    totals = mc._ec2_db_totals(client)
    # admin.orders is skipped; the app database still contributes its dbStats.
    assert totals is not None
    assert totals == {"data_size": 1000, "storage_size": 2000, "index_size": 4096}


def test_profiler_checks_admin_not_local_or_config(client):
    mc._ec2_collect_profiler_data(client)
    assert {db for db, cmd in client.commands if cmd == "profile"} == {"admin", "app"}


def test_cost_estimator_csv_has_admin_collection(client, tmp_path, monkeypatch):
    monkeypatch.setattr(pymongo, "MongoClient", lambda *a, **k: client)
    monkeypatch.setattr(mc, "_run_compression_review", lambda uri: {})
    monkeypatch.setattr(mc, "_URI_CLUSTER_NAME", None)
    mc.generate_sizing_csv("mongodb://h:27017/", {}, {}, 95, tmp_path)
    rows = list(csv.DictReader(open(tmp_path / "cost-estimator.csv")))
    assert sorted((r["Database_Name"], r["Collection_Name"]) for r in rows) == [
        ("admin", "orders"), ("app", "users")]


def test_index_compat_keeps_index_tool_guard_and_names_admin_collections(tmp_path, monkeypatch):
    cluster = tmp_path / "cluster"
    cluster.mkdir()
    (cluster / "collstats.json").write_text(json.dumps({"collections": [
        {"namespace": "admin.orders"}, {"namespace": "app.users"}]}))
    monkeypatch.setattr(mc, "_append_index_compat_to_summary", lambda *a, **k: None)
    report = mc._write_index_compat_report({}, ["app.users"], cluster, "5.0", "test")
    cov = report["coverage"]
    assert cov["complete"] is True
    assert cov["missing_from_dump"] == []
    assert cov["not_checked_admin_namespaces"] == ["admin.orders"]
    assert "admin.orders" in cov["note"]
    # a genuinely missing non-admin namespace is still an incomplete dump
    report = mc._write_index_compat_report({}, [], cluster, "5.0", "test")
    assert report["coverage"]["complete"] is False
    assert report["coverage"]["missing_from_dump"] == ["app.users"]


def test_index_compat_database_check_still_excludes_admin(monkeypatch):
    seen = {}

    class C:
        def __init__(self, *a, **k):
            self.admin = self

        def command(self, name, **kw):
            seen.update(kw)
            return {"databases": []}

        def close(self):
            pass

    monkeypatch.setattr(pymongo, "MongoClient", C)
    mc._user_database_names("mongodb://h/")
    assert seen["filter"] == {"name": {"$nin": ["admin", "config", "local"]}}
