"""Issue 67: the works are asked in groups, without losing any that the groups do not bring."""
import json
import threading
from urllib.parse import unquote

import pandas as pd
import pytest
import requests

from bibfusion import openalex, progress
from bibfusion.modules import enrich_references_with_openalex, openalex_enrich_ref
from bibfusion.openalex import RunInterrupted

KEY = "secret-key"


def work(name, authors=1):
    ids = {"doi": f"https://doi.org/{name}", "id": f"https://openalex.org/W{abs(hash(name))}"}
    if name.startswith("W"):
        ids = {"doi": None, "id": f"https://openalex.org/{name}"}
    return {**ids, "title": name, "authorships": [{"author": {"display_name": "Ana Lee"}}] * authors}


class Server:
    """Fake OpenAlex. `only_alone`: works that the groups do not bring. `fail`: status by kind of query."""

    def __init__(self, monkeypatch, only_alone=(), truncated=(), unknown=(), fail=None):
        self.only_alone, self.truncated, self.unknown = set(only_alone), set(truncated), set(unknown)
        self.fail = fail or {}
        self.groups, self.single, self.lock = [], [], threading.Lock()
        monkeypatch.setattr(requests, "get", self.get)
        monkeypatch.setattr(openalex.time, "sleep", lambda _: None)

    def get(self, url, params=None, **kwargs):
        response = requests.Response()
        response.status_code = 200
        with self.lock:
            if "filter" in params:
                kind, names = params["filter"].split(":", 1)
                names = names.split("|")
                self.groups.append(names)
                hidden = self.only_alone | self.unknown
                found = [work(n, 100 if n in self.truncated else 1) for n in names if n.lower() not in hidden]
                body = {"results": found}
                response.status_code = self.fail.get("group", 200)
            else:
                name = unquote(url.rsplit("/works/")[1]).removeprefix("doi:")
                self.single.append(name)
                body = work(name, 1100 if name in self.truncated else 1)
                response.status_code = self.fail.get("single", 404 if name in self.unknown else 200)
        response._content = json.dumps(body).encode()
        return response


@pytest.fixture
def store(tmp_path):
    answers = progress.Progress(tmp_path / "run.sqlite")
    with openalex.saving_to(answers):
        yield answers
    answers.close()


def test_250_works_take_three_queries(monkeypatch, store):
    server = Server(monkeypatch)
    ids = [f"doi:10.1000/{n}" for n in range(250)]
    openalex.prefetch(ids + ids, KEY)
    assert sorted(map(len, server.groups)) == [50, 100, 100]
    assert [openalex.get_work(i, KEY)["title"] for i in ids] == [i[4:] for i in ids]
    assert server.single == []
    assert KEY.encode() not in store.path.read_bytes()

    openalex.prefetch(ids, KEY)  # when resuming
    assert len(server.groups) == 3


def test_works_missing_or_cut_in_the_groups_are_asked_alone(monkeypatch, store):
    server = Server(monkeypatch, only_alone=["10.1/old"], truncated=["10.1/big"], unknown=["10.1/none"])
    openalex.prefetch(["doi:10.1/A", "doi:10.1/old", "doi:10.1/big", "doi:10.1/none", "doi:10.1/x,y"], KEY)
    assert sorted(server.single) == ["10.1/big", "10.1/none", "10.1/old", "10.1/x,y"]
    assert openalex.get_work("doi:10.1/a")["title"] == "10.1/A"
    assert len(openalex.get_work("doi:10.1/big")["authorships"]) == 1100
    assert openalex.get_work("doi:10.1/none") is None
    assert len(server.single) == 4


@pytest.mark.parametrize("status", [429, 500, 400])
def test_if_the_groups_fail_every_work_is_asked_alone(monkeypatch, store, status):
    server = Server(monkeypatch, fail={"group": status})
    openalex.prefetch(["W1", "W2", "W3"], KEY)
    assert sorted(set(server.single) - {openalex.TEST_WORK}) == ["W1", "W2", "W3"]
    assert len(store) == 3


def test_a_rejected_key_stops_the_run_and_keeps_what_was_received(monkeypatch, store):
    server = Server(monkeypatch, only_alone=[f"10.1/{n}" for n in range(50)], fail={"single": 401})
    with pytest.raises(RunInterrupted):
        openalex.prefetch([f"doi:10.1/{n}" for n in range(60)], KEY)
    assert len(store) == 10
    assert len(server.single) <= openalex.WORKERS


def test_without_connection_it_stops_in_the_first_groups(monkeypatch, store):
    tries = []

    def get(url, params=None, **kwargs):
        tries.append(params)
        raise requests.ConnectionError

    monkeypatch.setattr(requests, "get", get)
    monkeypatch.setattr(openalex.time, "sleep", lambda _: None)
    with pytest.raises(RunInterrupted, match="no connection"):
        openalex.prefetch([f"doi:10.1000/{n}" for n in range(10_000)], KEY)
    assert len({p["filter"] for p in tries if "filter" in p}) <= 2 * openalex.WORKERS


def test_when_the_groups_reach_the_limit_the_rest_goes_one_by_one(monkeypatch, store):
    server = Server(monkeypatch, fail={"group": 429})
    openalex.prefetch([f"W{n}" for n in range(1500)], KEY)
    assert len(server.groups) <= 8 * openalex.WORKERS
    assert len(server.single) == len(store) == 1500


def test_without_saved_answers_it_does_nothing(monkeypatch):
    server = Server(monkeypatch)
    openalex.prefetch(["W1", "W2"])
    assert server.groups == server.single == []


def test_the_reference_steps_use_the_groups(monkeypatch, store):
    server = Server(monkeypatch)
    refs = pd.DataFrame([{"doi": d, "SR_ref": d, "CR_ref": d, "source_title": "J", "year": "2001", "authors": "LEE A"}
                         for d in ("10.1/a", "10.1/b", None)])
    assert list(enrich_references_with_openalex(refs, KEY)["title"][:2]) == ["10.1/a", "10.1/b"]
    cited = pd.DataFrame([{"SR": "S", "doi": "10.1/s", "cited_references": [f"https://openalex.org/W{n}" for n in (1, 2)]}])
    assert list(openalex_enrich_ref(cited, API_KEY_OPENALEX=KEY)["title"]) == ["W1", "W2"]
    assert len(server.groups) == 2 and server.single == []
