import sys
from argparse import Namespace
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import metrics_collector as mc  # noqa: E402


def _args(**kw):
    base = {"all": False, "granularity": None, "period": None}
    base.update(kw)
    return mc._apply_atlas_window_defaults(Namespace(**base))


def test_plain_run_is_the_sizing_run():
    a = _args()
    assert a.all is True and a.granularity == "PT5M"


def test_all_alias_unchanged():
    a = _args(all=True)
    assert a.all is True and a.granularity == "PT5M"


def test_granularity_only_keeps_custom_window():
    a = _args(granularity="PT1M")
    assert a.all is False and a.granularity == "PT1M" and a.period is None
    assert mc.GRANULARITY_RETENTION["PT1M"][1] == "P2D"


def test_period_only_uses_pt5m():
    a = _args(period="P7D")
    assert a.all is False and a.granularity == "PT5M" and a.period == "P7D"


def test_parser_defaults():
    src = Path(mc.__file__).read_text()
    assert 'parser.add_argument("--granularity", default=None' in src
