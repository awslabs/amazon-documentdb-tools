import json
import sys
from pathlib import Path

import pymongo
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import metrics_collector as mc  # noqa: E402

LABEL = "index compat scan via amazon-documentdb-tools index-tool"


def _fake_index_tool(tmp_path, dump_rc=0, dump_namespace=None):
    script = tmp_path / "documentdb_index_tool.py"
    write = ""
    if dump_namespace:
        db, coll = dump_namespace.split(".", 1)
        write = (f"    d = os.path.join(out, {db!r})\n"
                 f"    os.makedirs(d, exist_ok=True)\n"
                 f"    open(os.path.join(d, {coll!r} + '.metadata.json'), 'w').write('{{}}')\n")
    script.write_text(
        "import os, sys\n"
        "a = sys.argv\n"
        "if '--dump-indexes' in a:\n"
        "    out = a[a.index('--dir') + 1]\n"
        "    os.makedirs(out, exist_ok=True)\n"
        f"{write}"
        "    print('Completed writing index metadata to local folder: ' + out)\n"
        f"    sys.exit({dump_rc})\n"
        "if '--show-issues' in a:\n"
        "    print('No incompatibilities found.')\n")
    return script


class _FakeAdmin:
    def __init__(self, calls, databases):
        self.calls = calls
        self.databases = databases

    def command(self, name, **kwargs):
        self.calls.append((name, kwargs))
        return {"databases": [{"name": n} for n in self.databases], "ok": 1}


def _fake_client(monkeypatch, databases):
    calls = []

    class FakeClient:
        def __init__(self, host=None, **kwargs):
            self.admin = _FakeAdmin(calls, databases)

        def close(self):
            pass

    monkeypatch.setattr(pymongo, "MongoClient", FakeClient)
    return calls


@pytest.fixture
def no_failures(monkeypatch):
    monkeypatch.setattr(mc._Step, "_failures", [])


def test_empty_dump_on_cluster_without_user_collections_records_zero(
        tmp_path, monkeypatch, capsys, no_failures):
    tool = _fake_index_tool(tmp_path)
    monkeypatch.setattr(mc, "_resolve_documentdb_tool", lambda *a, **k: tool)
    calls = _fake_client(monkeypatch, [])
    cluster_dir = tmp_path / "cluster"
    with mc._Step(LABEL):
        mc._run_index_compat_scan("mongodb://h:27017/", str(cluster_dir))
    assert mc._Step.failures() == []
    report = json.loads((cluster_dir / "index_compat.json").read_text())
    assert report["incompatible_count"] == 0
    assert report["findings"] == []
    assert report["coverage"]["namespaces_dumped"] == 0
    assert [c[0] for c in calls] == ["listDatabases"]
    assert calls[0][1]["filter"] == {"name": {"$nin": ["admin", "config", "local"]}}
    mc._finish_with_step_summary()
    assert "PARTIAL SUCCESS" not in capsys.readouterr().out


def test_empty_dump_with_user_collections_still_raises(tmp_path, monkeypatch, no_failures):
    tool = _fake_index_tool(tmp_path)
    monkeypatch.setattr(mc, "_resolve_documentdb_tool", lambda *a, **k: tool)
    _fake_client(monkeypatch, ["app"])
    with pytest.raises(RuntimeError, match=r"produced no metadata \(rc=0\)"):
        mc._run_index_compat_scan("mongodb://h:27017/", str(tmp_path / "cluster"))
    assert not (tmp_path / "cluster" / "index_compat.json").exists()


def test_nonzero_dump_exit_still_raises(tmp_path, monkeypatch, no_failures):
    tool = _fake_index_tool(tmp_path, dump_rc=1, dump_namespace="app.users")
    monkeypatch.setattr(mc, "_resolve_documentdb_tool", lambda *a, **k: tool)
    calls = _fake_client(monkeypatch, [])
    with pytest.raises(RuntimeError, match=r"produced no metadata \(rc=1\)"):
        mc._run_index_compat_scan("mongodb://h:27017/", str(tmp_path / "cluster"))
    assert calls == []


def test_nonempty_dump_skips_the_database_check(tmp_path, monkeypatch, no_failures):
    tool = _fake_index_tool(tmp_path, dump_namespace="app.users")
    monkeypatch.setattr(mc, "_resolve_documentdb_tool", lambda *a, **k: tool)
    calls = _fake_client(monkeypatch, ["app"])
    cluster_dir = tmp_path / "cluster"
    report = mc._run_index_compat_scan("mongodb://h:27017/", str(cluster_dir))
    assert report["coverage"]["namespaces_dumped"] == 1
    assert report["incompatible_count"] == 0
    assert calls == []
