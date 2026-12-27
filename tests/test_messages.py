import io
import sys

import requests

from bibfusion import messages


def test_same_style_and_counts(capsys):
    messages.section("Scopus")
    messages.done("File read", messages.count(1, "record"))
    messages.done("Authors", messages.count(1200, "person", "people"))
    assert capsys.readouterr().out == "\n\u25cf Scopus\n  \u2713 File read \u00b7 1 record\n  \u2713 Authors \u00b7 1,200 people\n"


def test_output_without_unicode_does_not_fail(monkeypatch):
    raw = io.BytesIO()
    monkeypatch.setattr(sys, "stdout", io.TextIOWrapper(raw, encoding="cp1252", newline="\n"))
    messages.done("Ready", "3 \u2192 2")
    assert raw.getvalue().decode("cp1252") == "  + Ready - 3 -> 2\n"


def test_reason_hides_the_url():
    response = requests.Response()
    response.status_code = 401
    assert messages.reason(requests.HTTPError("url?api_key=SECRET", response=response)) == "HTTP error 401"
    assert messages.reason(requests.ConnectionError("url?api_key=SECRET")) == "ConnectionError"
    assert messages.reason(ValueError("bad row")) == "ValueError: bad row"


def test_duration():
    assert [messages.duration(s) for s in (5, 65, 3700)] == ["5 s", "1 min 5 s", "1 h 1 min"]
