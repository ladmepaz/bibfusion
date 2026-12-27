import importlib.util
import io
import os
import subprocess
import sys

import pytest

from bibfusion import _worker, gui

ROOT = os.path.join(os.path.dirname(__file__), "..")


@pytest.fixture
def launcher(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location("run_bibfusion", os.path.join(ROOT, "run_bibfusion.py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "ROOT", str(tmp_path))
    monkeypatch.setattr(sys, "argv", ["run_bibfusion.py"])
    return module


def _make_env(tmp_path, name):
    parts = ("Scripts", "python.exe") if sys.platform == "win32" else ("bin", "python")
    python = tmp_path.joinpath(name, *parts)
    python.parent.mkdir(parents=True)
    python.write_text("")
    (tmp_path / name / "pyvenv.cfg").write_text("")
    return str(python)


def test_finds_environments_with_any_name(tmp_path, launcher):
    (tmp_path / "data").mkdir()
    expected = [_make_env(tmp_path, ".bibfusion"), _make_env(tmp_path, "other"), sys.executable]
    assert launcher.find_pythons() == expected


def test_uses_the_first_environment_that_works(tmp_path, launcher, monkeypatch):
    broken, good = _make_env(tmp_path, "a"), _make_env(tmp_path, "b")
    monkeypatch.setattr(launcher, "import_error", lambda python, env: "broken" if python == broken else None)
    calls = []
    monkeypatch.setattr(subprocess, "call", lambda command, **k: calls.append(command) or 0)
    assert launcher.main() == 0
    assert calls == [[good, "-m", "bibfusion"]]


def test_explains_what_is_missing(tmp_path, launcher, monkeypatch, capsys):
    monkeypatch.setattr(launcher, "import_error", lambda *a: "No module named 'rapidfuzz'")
    assert launcher.main() == 1
    assert "-m venv" in capsys.readouterr().out
    env = _make_env(tmp_path, ".bibfusion")
    assert launcher.main() == 1
    out = capsys.readouterr().out
    assert "rapidfuzz" in out and f'"{env}" -m pip install -r' in out


def test_worker_signal_reports_the_requests():
    class Stop(Exception):
        pass

    def wait(_):
        raise Stop

    stream = io.StringIO()
    with pytest.raises(Stop):
        _worker._signal(stream, wait)
    assert stream.getvalue() == "@@signal 0\n"
    assert gui.SIGNAL == _worker.SIGNAL
