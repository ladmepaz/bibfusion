import os

import pandas as pd
import pytest
import requests

from bibfusion import preflight
from bibfusion.preflight import ERROR, OK, WARNING

FILES = os.path.join(os.path.dirname(__file__), "files")
WOS = os.path.join(FILES, "wos.txt")
SCOPUS = os.path.join(FILES, "scopus.csv")
COUNTRY = os.path.join(os.path.dirname(__file__), "..", "data", "country.csv")
KEY = "secret-key"


class Response:
    def __init__(self, status_code):
        self.status_code = status_code
        self.ok = status_code < 400


@pytest.fixture
def scimago(tmp_path):
    path = tmp_path / "scimago.csv"
    path.write_text("Sourceid,Title,Issn,eIssn,year,journal_abbr\n1,CELL,1,2,2020,CELL\n", encoding="utf-8")
    return str(path)


def test_sample_files_pass():
    assert preflight.check_wos(WOS).status == OK
    assert preflight.check_scopus(SCOPUS).status == OK
    assert preflight.check_country(COUNTRY).status == OK


@pytest.mark.parametrize("check, name", [
    (preflight.check_wos, "x.txt"), (preflight.check_scopus, "x.csv"),
    (preflight.check_scimago, "x.csv"), (preflight.check_country, "x.csv"),
])
def test_missing_empty_and_wrong_files(tmp_path, check, name):
    path = tmp_path / name
    assert check(str(path)).status == ERROR
    path.write_text("", encoding="utf-8")
    assert "empty" in check(str(path)).message
    path.write_text("something else\n", encoding="utf-8")
    assert check(str(path)).status == ERROR
    assert check(str(tmp_path)).status == ERROR


def test_wos_without_cited_references(tmp_path):
    path = tmp_path / "wos.txt"
    path.write_text("FN X\nVR 1.0\nPT J\nAU Lee, A\nTI A title\nER\n", encoding="utf-8")
    result = preflight.check_wos(str(path))
    assert result.status == ERROR and "cited references" in result.message


def test_wos_bad_encoding_after_the_header(tmp_path):
    path = tmp_path / "wos.txt"
    path.write_bytes(b"FN X\nVR 1.0\nPT J\nAU Lee, A\nCR Ref\nTI Caf\xe9\nER\n")
    result = preflight.check_wos(str(path))
    assert result.status == ERROR and "UTF-8" in result.message


def test_scopus_names_the_missing_columns(tmp_path):
    path = tmp_path / "scopus.csv"
    pd.read_csv(SCOPUS, nrows=2).drop(columns=["DOI", "References"]).to_csv(path, index=False)
    result = preflight.check_scopus(str(path))
    assert result.status == ERROR
    assert "DOI, References." in result.message


def test_scimago_original_download_is_rejected(tmp_path, scimago):
    assert preflight.check_scimago(scimago).status == OK
    path = tmp_path / "original.csv"
    path.write_text("Rank;Sourceid;Title;Issn\n1;2;CELL;3\n", encoding="utf-8")
    assert "journal_abbr" in preflight.check_scimago(str(path)).message


def test_output_reports_previous_and_locked_results(tmp_path, monkeypatch):
    wos = str(tmp_path / "wos.txt")
    assert preflight.check_output([wos], None).status == OK
    assert list(tmp_path.iterdir()) == []

    results = tmp_path / "WoS_results"
    results.mkdir()
    (results / "Article.csv").write_text("data", encoding="utf-8")
    assert preflight.check_output([wos], None).status == WARNING
    assert (results / "Article.csv").read_text(encoding="utf-8") == "data"

    real_open = open

    def locked_open(file, *args, **kwargs):
        if str(file).endswith("Article.csv"):
            raise PermissionError
        return real_open(file, *args, **kwargs)

    monkeypatch.setattr("builtins.open", locked_open)
    result = preflight.check_output([wos], None)
    assert result.status == ERROR and "Article.csv" in result.message


@pytest.mark.parametrize("code, status", [(200, OK), (401, ERROR), (429, WARNING), (500, WARNING)])
def test_openalex_answers(monkeypatch, code, status):
    monkeypatch.setattr(preflight.time, "sleep", lambda _: None)
    monkeypatch.setattr(requests, "get", lambda *a, **k: Response(code))
    assert preflight.check_openalex(KEY).status == status


def test_openalex_offline_does_not_show_the_key(monkeypatch):
    monkeypatch.setattr(preflight.time, "sleep", lambda _: None)

    def fail(*args, **kwargs):
        raise requests.ConnectionError(f"https://api.openalex.org/?api_key={KEY}")

    monkeypatch.setattr(requests, "get", fail)
    result = preflight.check_openalex(KEY)
    assert result.status == WARNING and KEY not in result.message
    assert preflight.check_openalex("").status == WARNING


def test_checks_run_in_order(monkeypatch, scimago):
    monkeypatch.setattr(requests, "get", lambda *a, **k: Response(200))
    results = list(preflight.iter_checks([WOS], SCOPUS, scimago, COUNTRY, KEY))
    assert [r.name for r in results] == [
        "WoS: wos.txt", "Scopus: scopus.csv", "Scimago", "Country", "Results folder", "OpenAlex",
    ]
    assert not preflight.has_errors(results)
    assert preflight.has_errors(preflight.iter_checks([], "", scimago, COUNTRY, KEY))


@pytest.mark.parametrize("text", ["abc123", ' "abc123", ', "abc123\n", 'API_KEY_OPENALEX="abc123",'])
def test_clean_key(text):
    assert preflight.clean_key(text) == "abc123"


def test_openalex_check_survives_a_short_failure(monkeypatch):
    monkeypatch.setattr(preflight.time, "sleep", lambda _: None)
    answers = [429, 503, 200]
    monkeypatch.setattr(requests, "get", lambda *a, **k: Response(answers.pop(0)))
    assert preflight.check_openalex(KEY).status == OK
