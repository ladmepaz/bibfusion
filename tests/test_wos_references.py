import pandas as pd
import pytest

from bibfusion import openalex
from bibfusion.modules import enrich_references_with_openalex

WORKS = {
    "doi:10.1/found": {"id": "https://openalex.org/W1", "title": "Found", "authorships": [],
                       "primary_location": {"source": {"display_name": "Nature"}}},
    "doi:10.1/no-source": {"id": "https://openalex.org/W2", "title": "No source", "primary_location": {"source": None}},
}


def references(*dois):
    return pd.DataFrame([
        {"doi": doi, "SR_ref": f"REF {n}", "CR_ref": f"CR {n}", "source_title": "J", "year": "2001", "authors": "LEE A"}
        for n, doi in enumerate(dois)
    ])


@pytest.fixture(autouse=True)
def fake_openalex(monkeypatch):
    def get_work(work_id, *args, **kwargs):
        if work_id == "doi:10.1/broken":
            raise ValueError("bad data")
        return WORKS.get(work_id)

    monkeypatch.setattr(openalex, "get_work", get_work)


def test_no_reference_is_lost():
    df = references("10.1/found", "10.1/no-source", "10.1/unknown", "10.1/broken", None)
    result = enrich_references_with_openalex(df, None)
    assert list(result["SR_ref"]) == list(df["SR_ref"])
    assert list(result["authors"]) == ["LEE A"] * 5
    assert list(result["title"][:2]) == ["Found", "No source"]
    assert result["title"][2:].isna().all()


def test_references_when_openalex_has_none_of_them():
    assert len(enrich_references_with_openalex(references("10.1/unknown", None), None)) == 2
