"""2.9.1: the enclosing repo is searched first, and compression-review runs as a subprocess."""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import metrics_collector as mc  # noqa: E402

REPO = Path(mc.__file__).resolve().parent.parent.parent


def test_resolver_finds_tools_in_the_enclosing_repo():
    # This test file sits inside the repo, as in the README install.
    p = mc._resolve_documentdb_tool(("performance", "compression-review", "compression-review.py"),
                                    auto_clone=False)
    assert p == REPO / "performance" / "compression-review" / "compression-review.py"
    p = mc._resolve_documentdb_tool(("compat-tool", "compat.py"), auto_clone=False)
    assert p == REPO / "compat-tool" / "compat.py"


def _fake_tool(tmp_path, body):
    script = tmp_path / "compression-review.py"
    script.write_text(body)
    return script


def test_run_compression_review_parses_the_csv(tmp_path, monkeypatch):
    script = _fake_tool(tmp_path, (
        "import sys\n"
        "a = sys.argv\n"
        "alias = a[a.index('--server-alias') + 1]\n"
        "assert a[a.index('--compressor') + 1] == 'zstd-3-dict'\n"
        "assert a[a.index('--sample-size') + 1] == '1000'\n"
        "open(alias + '-20261208000000-compression-review.csv', 'w').write(\n"
        "    'compressor,zstd-3-dict\\n\\n'\n"
        "    'dbName,collName,numDocs,avgDocSize,projectedCompRatio\\n'\n"
        "    'app,users,10,100,4.25\\n'\n"
        "    'app,bad,10,100,x\\n')\n"))
    monkeypatch.setattr(mc, "_resolve_documentdb_tool", lambda *a, **k: script)
    assert mc._run_compression_review("mongodb://u:secret@h:27017/") == {"app.users": 4.25}


def test_run_compression_review_raises_with_masked_password(tmp_path, monkeypatch):
    script = _fake_tool(tmp_path, (
        "import sys\n"
        "sys.stderr.write('auth failed for mongodb://u:secret@h:27017/')\n"
        "sys.exit(1)\n"))
    monkeypatch.setattr(mc, "_resolve_documentdb_tool", lambda *a, **k: script)
    with pytest.raises(RuntimeError) as e:
        mc._run_compression_review("mongodb://u:secret@h:27017/")
    assert "exited 1" in str(e.value)
    assert "secret" not in str(e.value)


def test_run_compression_review_raises_when_no_csv(tmp_path, monkeypatch):
    script = _fake_tool(tmp_path, "pass\n")
    monkeypatch.setattr(mc, "_resolve_documentdb_tool", lambda *a, **k: script)
    with pytest.raises(RuntimeError, match="no CSV"):
        mc._run_compression_review("mongodb://h:27017/")


def test_finish_with_step_summary_exits_2_after_a_failed_step(monkeypatch, capsys):
    monkeypatch.setattr(mc._Step, "_failures", [])
    with mc._Step("demo step"):
        raise RuntimeError("boom")
    with pytest.raises(SystemExit) as e:
        mc._finish_with_step_summary()
    assert e.value.code == 2
    assert "demo step: RuntimeError: boom" in capsys.readouterr().out


def test_finish_with_step_summary_clean(monkeypatch, capsys):
    monkeypatch.setattr(mc._Step, "_failures", [])
    mc._finish_with_step_summary()
    assert "Done!" in capsys.readouterr().out


def test_ec2_and_onp_dispatch_call_the_step_summary():
    src = Path(mc.__file__).read_text()
    for pre in ("_ec2_preflight(args)", "_onp_preflight(args)"):
        block = src.split(f"ctx = {pre}", 1)[1].split("return", 1)[0]
        assert "_finish_with_step_summary()" in block


def test_run_compression_review_timeout_hides_the_uri(tmp_path, monkeypatch):
    script = _fake_tool(tmp_path, "import time\ntime.sleep(5)\n")
    monkeypatch.setattr(mc, "_resolve_documentdb_tool", lambda *a, **k: script)
    with pytest.raises(RuntimeError) as e:
        mc._run_compression_review("mongodb://u:secret@h:27017/", timeout=1)
    assert "did not finish" in str(e.value)
    assert "secret" not in str(e.value) and e.value.__cause__ is None


def test_resolver_ignores_a_parent_that_is_not_a_git_checkout(tmp_path, monkeypatch):
    # <tmp>/migration/metrics-collector/metrics_collector.py with a planted tool two levels up
    fake_dir = tmp_path / "migration" / "metrics-collector"
    fake_dir.mkdir(parents=True)
    planted = tmp_path / "compat-tool" / "compat.py"
    planted.parent.mkdir()
    planted.write_text("print('planted')\n")
    monkeypatch.setattr(mc, "__file__", str(fake_dir / "metrics_collector.py"))
    monkeypatch.chdir(tmp_path / "migration")
    with pytest.raises(RuntimeError, match="auto_clone is off"):
        mc._resolve_documentdb_tool(("compat-tool", "compat.py"), auto_clone=False)
    (tmp_path / ".git").mkdir()
    assert mc._resolve_documentdb_tool(("compat-tool", "compat.py"), auto_clone=False) == planted
