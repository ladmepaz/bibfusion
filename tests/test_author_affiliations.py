"""Issue 73: an author can have several affiliations, and each one must be of the right author."""
import pandas as pd
import pytest

from bibfusion import openalex
from bibfusion.modules import (
    enrich_references_with_openalex, enrich_wos_with_openalex_authors, get_wos_author_data, get_wos_references,
    merge_wos_ref)
from bibfusion.modules.author_affiliations import EDGE_COLUMNS, build_author_affiliation_edges


def article(names="LEE, ANA; DIAZ, BETO; RUIZ, CARLA; SOTO, DAVID", **values):
    return pd.DataFrame([{"SR": "S1", "author": names, "author_full_names": names, "ismainarticle": "TRUE", **values}])


def tables(df):
    raw = get_wos_author_data(df)
    return raw, build_author_affiliation_edges(raw, df)


def test_four_authors_with_five_affiliations():
    raw, edges = tables(article(affiliations=(
        "[LEE, ANA; DIAZ, BETO] UNIV A, PERU.; [LEE, ANA] UNIV B, CHILE.; "
        "[RUIZ, CARLA] UNIV C, SPAIN.; [SOTO, DAVID] UNIV D, CUBA.")))
    assert list(edges.columns) == EDGE_COLUMNS
    assert edges[["AuthorOrder", "AffiliationRaw", "affiliation_rank", "is_primary"]].values.tolist() == [
        [1, "UNIV A, PERU.", 1, True], [1, "UNIV B, CHILE.", 2, False], [2, "UNIV A, PERU.", 1, True],
        [3, "UNIV C, SPAIN.", 1, True], [4, "UNIV D, CUBA.", 1, True]]
    assert set(edges["source"]) == {"wos_affiliations"}
    assert raw["Affiliation"][0] == "UNIV A, PERU."
    assert raw["AffiliationsAll"][0] == "UNIV A, PERU.; UNIV B, CHILE."


@pytest.mark.parametrize("affiliation_2", ["UNIV A; UNIV B", "UNIV A; UNIV B; UNIV C; UNIV D"])
def test_a_list_without_authors_is_not_assigned(affiliation_2):
    raw, edges = tables(article(affiliation_2=affiliation_2, affiliations="UNIV A, PERU.; UNIV B, CHILE."))
    assert len(edges) == 0
    assert set(raw["Affiliation"]) == {""}


@pytest.mark.parametrize("values, source", [
    ({"affiliations": "UNIV A, PERU.; UNIV B, CHILE."}, "wos_affiliations"),
    ({"affiliation_2": "UNIV A, PERU.; UNIV B, CHILE."}, "affiliation_2"),
])
def test_a_single_author_has_all_of_them(values, source):
    _, edges = tables(article(names="LEE, ANA", **values))
    assert list(edges["AffiliationRaw"]) == ["UNIV A, PERU.", "UNIV B, CHILE."]
    assert set(edges["source"]) == {source}


def test_openalex_completes_articles_and_references(monkeypatch):
    def place(name, code):
        return {"display_name": name, "country_code": code}

    work = {"id": "https://openalex.org/W1", "authorships": [
        {"author": {"display_name": "Ana Lee", "id": "https://openalex.org/A1"},
         "institutions": [place("Univ A", "PE"), place("Univ [B]", "CL")]},
        {"author": {"display_name": "Beto Diaz", "id": "https://openalex.org/A2"}, "institutions": []},
    ]}
    monkeypatch.setattr(openalex, "get_work", lambda *a, **k: work)
    main = article(names="LEE, ANA; DIAZ, BETO", doi="10.1/a", affiliations="[DIAZ, BETO] UNIV C, CUBA.",
                   source_title="J", references="LEE A, 2001, J TEST, DOI 10.1000/b")
    main = enrich_wos_with_openalex_authors(main, keep_raw=False)
    refs, _ = get_wos_references(main)
    merged = merge_wos_ref(main, enrich_references_with_openalex(refs, None))
    _, edges = tables(merged)
    assert edges[["SR", "OpenAlexAuthorID", "AffiliationRaw", "source"]].values.tolist() == [
        ["S1", "https://openalex.org/A1", "UNIV A, PE", "openalex"],
        ["S1", "https://openalex.org/A1", "UNIV (B), CL", "openalex"],
        ["S1", "https://openalex.org/A2", "UNIV C, CUBA.", "wos_affiliations"],
        ["LEE A, 2001, J TEST", "https://openalex.org/A1", "UNIV A, PE", "openalex"],
        ["LEE A, 2001, J TEST", "https://openalex.org/A1", "UNIV (B), CL", "openalex"]]
