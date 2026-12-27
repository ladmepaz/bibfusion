import json

import pytest
import requests

from bibfusion import openalex, progress
from bibfusion.openalex import RunInterrupted

KEY = "secret-key"


class Server:
    """Fake OpenAlex: each item of `answers` is a status, a body or an exception; then it is always 200."""

    def __init__(self, monkeypatch, answers=()):
        self.answers = list(answers)
        self.asked = []
        monkeypatch.setattr(requests, "get", self.get)
        monkeypatch.setattr(openalex.time, "sleep", lambda _: None)

    def get(self, url, params=None, **kwargs):
        self.asked.append((url.rsplit("/works/")[1], params))
        answer = self.answers.pop(0) if self.answers else 200
        if isinstance(answer, Exception):
            raise answer
        response = requests.Response()
        response.status_code = answer if isinstance(answer, int) else 200
        response._content = b'{"id": "W1"}' if isinstance(answer, int) else answer
        return response


@pytest.fixture
def store(tmp_path):
    answers = progress.Progress(tmp_path / "p" / "run.sqlite")
    with openalex.saving_to(answers):
        yield answers
    answers.close()


def test_answers_are_saved_and_not_asked_again(monkeypatch, store):
    server = Server(monkeypatch, [200, 404])
    for _ in range(2):
        assert openalex.get_work("W1", KEY) == {"id": "W1"}
        assert openalex.get_work("doi:10.1/x", KEY) is None
    assert len(server.asked) == 2
    assert KEY.encode() not in store.path.read_bytes()


def test_a_short_cut_is_retried(monkeypatch, store):
    server = Server(monkeypatch, [requests.ConnectionError("cut"), 503, 429, 200])
    assert openalex.get_work("W1", KEY) == {"id": "W1"}
    assert len(server.asked) == 4


@pytest.mark.parametrize(
    "answer", [requests.ConnectionError(f"url?api_key={KEY}"), 429, 401, b"<html>public network login</html>"]
)
def test_a_long_failure_stops_the_run(monkeypatch, store, capsys, answer):
    Server(monkeypatch, [answer] * 50)
    with pytest.raises(RunInterrupted) as error:
        openalex.get_work("W1", KEY)
    assert KEY not in str(error.value) + capsys.readouterr().out
    assert len(store) == 0


def test_one_broken_work_does_not_stop_the_run(monkeypatch, store):
    Server(monkeypatch, [500] * (len(openalex.RETRY_WAITS) + 1))
    assert openalex.get_work("W1", KEY) is None
    assert len(store) == 0  # asked again in a later run


def test_without_key_the_parameter_is_not_sent(monkeypatch):
    server = Server(monkeypatch)
    openalex.get_work("W1")
    assert "api_key" not in server.asked[0][1]


def test_progress_depends_on_the_content_of_the_files(tmp_path):
    a, copy, other = (tmp_path / name for name in ("a.txt", "copy.txt", "other.txt"))
    a.write_text("one")
    copy.write_text("one")
    other.write_text("two")
    path = progress.path_for([str(a)], None)
    assert path == progress.path_for([str(copy)], None)
    assert path != progress.path_for([str(other)], None)
    assert path != progress.path_for(None, str(a))


def test_progress_survives_until_the_run_finishes(tmp_path):
    path = tmp_path / "run.sqlite"
    assert progress.saved(path) is None
    first = progress.Progress(path)
    first.put("w1", {"id": "W1"})
    first.close()
    assert progress.saved(path)[0] == 1

    second = progress.Progress(path)
    assert second.get("w1") == {"id": "W1"}
    assert second.get("w2") is progress.MISSING
    second.finish()
    assert not path.exists()


def test_start_over_and_damaged_file(tmp_path):
    path = tmp_path / "run.sqlite"
    first = progress.Progress(path)
    first.put("w1", json.loads("{}"))
    first.close()
    again = progress.Progress(path, resume=False)
    assert len(again) == 0
    again.close()

    path.write_bytes(b"not a database" * 100)
    assert progress.saved(path) is None
    new = progress.Progress(path)
    assert len(new) == 0
    new.close()


def test_results_belong_to_the_last_run_of_the_folder(tmp_path, monkeypatch):
    monkeypatch.setattr(progress, "FOLDER", tmp_path / "progress")
    one, two = progress.FOLDER / "one.sqlite", progress.FOLDER / "two.sqlite"
    folders = [str(tmp_path / "WoS_results"), str(tmp_path / "Scopus_results")]
    assert not progress.owns_results(one, folders)
    progress.mark_results(one, folders)
    assert progress.owns_results(one, folders)
    progress.mark_results(two, folders[:1])
    assert not progress.owns_results(one, folders)
