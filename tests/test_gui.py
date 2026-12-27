import time
import tkinter as tk

import pytest

from bibfusion import credentials, gui, messages, preflight, progress
from bibfusion.preflight import ERROR, OK, CheckResult

KEY = "good-key"


def open_root():
    # On Windows, Tk sometimes fails to read its own files when several windows open in a row
    for _ in range(5):
        try:
            return tk.Tk()
        except tk.TclError as e:
            error = str(e)
            time.sleep(0.3)
    pytest.skip(f"no window available: {error[:80]}")


@pytest.fixture
def app(monkeypatch, tmp_path):
    monkeypatch.setattr(progress, "FOLDER", tmp_path / "progress")
    saved = {"key": ""}
    monkeypatch.setattr(credentials, "load", lambda: saved["key"])
    monkeypatch.setattr(credentials, "save", lambda key: saved.update(key=key))
    monkeypatch.setattr(credentials, "delete", lambda: saved.update(key=""))
    monkeypatch.delenv("OPENALEX_API_KEY", raising=False)
    monkeypatch.setattr(gui, "CHECK_DELAY_MS", 1)
    monkeypatch.setattr(preflight, "check_scopus", lambda path: CheckResult("Scopus", OK, "1 record"))
    monkeypatch.setattr(preflight, "check_scimago", lambda path: CheckResult("Scimago", OK, "found"))
    monkeypatch.setattr(preflight, "check_country", lambda path: CheckResult("Country", OK, "found"))
    monkeypatch.setattr(preflight, "check_output", lambda *a: CheckResult("Results folder", OK, "ready"))
    monkeypatch.setattr(
        preflight, "check_openalex", lambda key: CheckResult("OpenAlex", OK if key == KEY else ERROR, "checked")
    )
    root = open_root()
    root.withdraw()
    window = gui.App(root)
    window.saved = saved
    yield window
    root.destroy()


def wait(app, condition):
    limit = time.time() + 5
    while not condition():
        assert time.time() < limit
        app.root.update()
        time.sleep(0.005)


def settle(app):
    wait(app, lambda: not app.timers and len(app.results) == len(preflight.FIELDS))


def test_key_is_checked_and_saved_before_choosing_files(app):
    app.remember.set(True)
    app.vars["api_key"].set(KEY)
    settle(app)
    assert app.results["api_key"][0].status == OK
    assert app.saved["key"] == KEY
    assert str(app.start_button["state"]) == "disabled"


@pytest.mark.parametrize("order", [("api_key", "scopus"), ("scopus", "api_key")])
def test_fields_can_be_filled_in_any_order(app, order):
    values = {"api_key": KEY, "scopus": "x.csv"}
    for field in order:
        app.vars[field].set(values[field])
        settle(app)
    assert str(app.start_button["state"]) == "normal"


def test_a_change_only_checks_its_field(app, monkeypatch):
    settle(app)
    app.vars["api_key"].set(KEY)
    settle(app)
    monkeypatch.setattr(preflight, "check_openalex", lambda key: pytest.fail("checked again"))
    app.vars["scopus"].set("x.csv")
    settle(app)
    assert app.results["api_key"][0].status == OK


def test_a_slow_file_does_not_delay_the_key(app, monkeypatch):
    settle(app)
    release = []

    def slow(path):
        while not release:
            time.sleep(0.005)
        return CheckResult("Scopus", OK, "1 record")

    monkeypatch.setattr(preflight, "check_scopus", slow)
    app.vars["scopus"].set("big.csv")
    app.vars["api_key"].set(KEY)
    wait(app, lambda: "api_key" in app.results)
    assert "scopus" not in app.results
    release.append(True)
    settle(app)


def test_saved_progress_offers_to_resume(app, tmp_path):
    export = tmp_path / "scopus.csv"
    export.write_text("data")
    app.vars["scopus"].set(str(export))
    settle(app)
    assert app.start_button["text"] == "Start"

    answers = progress.Progress(progress.path_for(None, str(export)))
    answers.put("w1", {})
    answers.close()
    app.check()
    settle(app)
    assert app.start_button["text"] == "Resume"
    assert "1 OpenAlex query" in app.saved_label["text"]


def test_paused_run_says_why_and_can_be_resumed(app):
    app.started_at = time.monotonic()
    app._on_log(f"  {messages.ERROR} There is no connection with OpenAlex.\n")
    app._on_finished(gui.INTERRUPTED, (5, None))
    assert app.run_title["text"] == "Paused"
    assert "no connection" in app.run_step["text"] and "5 OpenAlex queries" in app.run_step["text"]
    assert app.resume_button.winfo_manager() == "pack"


def test_start_over_asks_first(app, monkeypatch):
    runs = []
    monkeypatch.setattr(app, "_run", lambda inputs: runs.append(app.start_over))
    app.vars["scopus"].set("x.csv")
    app.vars["api_key"].set(KEY)
    settle(app)
    for answer in (False, True):
        monkeypatch.setattr(gui.messagebox, "askyesno", lambda *a, **k: answer)
        app._start_over()
        settle(app)
    app.start()
    settle(app)
    assert runs == [True, False]


@pytest.mark.parametrize("same_run, start_over, asks", [(True, False, 0), (False, False, 1), (False, True, 0)])
def test_resume_only_asks_about_results_of_another_run(app, monkeypatch, tmp_path, same_run, start_over, asks):
    export = tmp_path / "scopus.csv"
    export.write_text("data")
    path = progress.path_for(None, str(export))
    answers = progress.Progress(path)
    answers.put("w1", {})
    answers.close()
    if same_run:
        progress.mark_results(path, preflight.output_dirs([], str(export)))
    previous = CheckResult("Results folder", preflight.WARNING, "Results of a previous run exist")
    monkeypatch.setattr(preflight, "check_output", lambda *a: previous)
    questions = []
    monkeypatch.setattr(gui.messagebox, "askyesno", lambda title, text, **k: questions.append(text))  # answers "No"

    app.vars["scopus"].set(str(export))
    app.vars["api_key"].set(KEY)
    settle(app)
    assert app.summary["text"].startswith("Ready to resume.")
    monkeypatch.setattr(gui.subprocess, "Popen", lambda *a, **k: (_ for _ in ()).throw(OSError("not in tests")))
    monkeypatch.setattr(gui.messagebox, "showerror", lambda *a, **k: None)
    app.start_over = start_over
    app._run(app._read_inputs())
    assert len(questions) == asks
    if asks:
        assert "Your saved progress is kept" in questions[0] and "Resume anyway?" in questions[0]
