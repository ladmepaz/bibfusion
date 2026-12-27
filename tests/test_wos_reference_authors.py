"""Issue 32: the authors and affiliations of the references must reach the final tables."""
import pandas as pd
import pytest

from bibfusion import openalex
from bibfusion.modules import (
    enrich_references_with_openalex,
    enrich_wos_with_openalex_authors,
    extract_countries,
    get_wos_author_data,
    get_wos_references,
    merge_wos_ref,
)
from bibfusion.modules.author_names import cited_author_to_wos, openalex_name_to_wos, openalex_names_to_wos

DOI = "10.25300/misq/2014/38.2.04"
HK = {"display_name": "City University of Hong Kong", "country_code": "HK"}
UK = {"display_name": "Queen's University Belfast", "country_code": "GB"}


def authorship(name, *institutions, id="A1", orcid=None):
    return {"author": {"display_name": name, "id": f"https://openalex.org/{id}", "orcid": orcid},
            "institutions": list(institutions)}


WORK = {
    "id": "https://openalex.org/W9715319", "title": "Trust",
    "authorships": [
        authorship("Yulin Fang", HK, UK, id="A1", orcid="https://orcid.org/0000-0002-7595-5261"),
        authorship(None, HK, id="A2"),
        authorship("Patrick McCole", UK, id="A3"),
        authorship("Kai H. Lim", id="A4"),
    ],
}


@pytest.fixture(autouse=True)
def fake_openalex(monkeypatch):
    works = {f"doi:{DOI}": WORK}
    monkeypatch.setattr(openalex, "get_work", lambda work_id, *a, **k: works.get(work_id.lower()))


def main_article(references="", **values):
    return pd.DataFrame([{
        "SR": "LEE A, 2020, J TEST", "author": "LEE, A", "author_full_names": "LEE, ANA", "source_title": "J TEST",
        "affiliations": "[LEE, ANA] UNIV TEST, BOGOTA, COLOMBIA.", "references": references, "doi": pd.NA, **values,
    }])


def run(references):
    main = main_article(references)
    refs, _ = get_wos_references(main)
    merged = merge_wos_ref(main, enrich_references_with_openalex(refs, None))
    return merged, get_wos_author_data(merged)


def test_reference_authors_and_affiliations_reach_the_author_table():
    merged, authors = run(f"FANG YL, 2014, MIS QUART, V38, P407, DOI {DOI.upper()}")
    ref = merged[merged["ismainarticle"] == "FALSE"].iloc[0]
    assert ref["author"] == ref["author_full_names"] == "FANG, YULIN; MCCOLE, PATRICK; LIM, KAI H."

    rows = authors[authors["SR"] == "FANG YL, 2014, MIS QUART"]
    assert list(rows["AuthorName"]) == ["FANG Y", "MCCOLE P", "LIM KH"]
    assert list(rows["Affiliation"]) == ["CITY UNIVERSITY OF HONG KONG, HK", "QUEEN'S UNIVERSITY BELFAST, GB", ""]
    assert list(rows["OpenAlexAuthorID"]) == [f"https://openalex.org/{a}" for a in ("A1", "A3", "A4")]
    assert list(rows["Orcid"]) == ["0000-0002-7595-5261", "", ""]


def test_reference_unknown_to_openalex_keeps_its_cited_author():
    _, authors = run("KNIGHT GA, 2004, J INT BUS STUD; WORLD BANK, 2010, REPORT; [ANONYMOUS], 1999, TIMES")
    refs = authors[authors["SR"] != "LEE A, 2020, J TEST"]
    assert list(refs["AuthorName"]) == ["KNIGHT GA"]


def test_repeated_reference_keeps_the_completed_one():
    merged, _ = run(f"FANG YL, 2014, MIS QUART, DOI 10.1/UNKNOWN; FANG YL, 2014, MIS QUART, DOI {DOI}")
    refs = merged[merged["ismainarticle"] == "FALSE"]
    assert len(refs) == 1
    assert refs.iloc[0]["title"] == "TRUST"


def test_article_wins_over_its_own_reference_and_inputs_are_not_modified():
    main = main_article("LEE A, 2020, J TEST")
    refs, _ = get_wos_references(main)
    enriched = enrich_references_with_openalex(refs, None)
    before = main.copy(), enriched.copy()
    assert list(merge_wos_ref(main, enriched)["ismainarticle"]) == ["TRUE"]
    pd.testing.assert_frame_equal(main, before[0])
    pd.testing.assert_frame_equal(enriched, before[1])


def test_main_article_keeps_its_affiliations_after_openalex():
    main = main_article(
        doi=DOI, author_full_names="FANG, YULIN;MCCOLE, P.;LIM, KAI H.",
        affiliations="[FANG, YULIN; LIM, KAI H.] CITY UNIV HONG KONG, PEOPLES R CHINA.; [MCCOLE, P.] QUEENS UNIV, ENGLAND.",
    )
    authors = get_wos_author_data(enrich_wos_with_openalex_authors(main, keep_raw=False))
    assert list(authors["AuthorFullName"]) == ["FANG, YULIN", "MCCOLE, PATRICK", "LIM, KAI H."]
    assert list(authors["Affiliation"]) == [
        "CITY UNIV HONG KONG, PEOPLES R CHINA.", "QUEENS UNIV, ENGLAND.", "CITY UNIV HONG KONG, PEOPLES R CHINA."]


@pytest.mark.parametrize("name, known, expected", [
    ("Yulin Fang", [], "FANG, YULIN"),
    ("José Pérez", [], "PEREZ, JOSE"),
    ("Peter van der Zwan", [], "VAN DER ZWAN, PETER"),
    ("Van Nguyen", [], "NGUYEN, VAN"),
    ("John Smith Jr.", [], "SMITH, JOHN JR."),
    ("Fang, Yulin", [], "FANG, YULIN"),
    ("Plato", [], "PLATO"),
    ("", [], ""),
    ("Aron O’Cass", [], "O'CASS, ARON"),
    ("Sebastián Robledo Giraldo", ["ROBLEDO GIRALDO, S"], "ROBLEDO GIRALDO, SEBASTIAN"),
    ("Fang Yulin", ["FANG, Y L"], "FANG, YULIN"),
    ("José Carlos Sánchez García", ["SANCHEZ, J C"], "SANCHEZ GARCIA, JOSE CARLOS"),
    ("Gloria Aparicio de Castro", ["APARICIO, G"], "APARICIO DE CASTRO, GLORIA"),
    ("Kenneth Mølbjerg Jørgensen", ["JORGENSEN, K M"], "JORGENSEN, KENNETH MOLBJERG"),
    ("Helena Yli‐Renko", ["YLIRENKO, H"], "YLI-RENKO, HELENA"),
    ("Yulin Fang", ["YULIN, P", "OTHER, X"], "FANG, YULIN"),
])
def test_name_order(name, known, expected):
    assert openalex_name_to_wos(name, known) == expected


def test_two_known_names_that_fit_decide_nothing():
    assert openalex_names_to_wos(["Yan Wang"], ["WANG, YONG", "WANG, YAN"]) == ["WANG, YAN"]


@pytest.mark.parametrize("cited, expected", [
    ("FANG YL", "FANG, Y L"), ("WIEDMANN K-P", "WIEDMANN, K P"), ("DE LA CRUZ M", "DE LA CRUZ, M"),
    ("WORLD BANK", ""), ("ANONYMOUS", ""), ("-", ""), (None, ""),
])
def test_cited_author(cited, expected):
    assert cited_author_to_wos(cited) == expected


def test_country_of_an_openalex_affiliation(tmp_path):
    codes = tmp_path / "country.csv"
    codes.write_text("name;alpha-2;alpha-3\nColombia;CO;COL\nGermany;DE;DEU\n", encoding="utf-8")
    df = extract_countries(pd.DataFrame({"Affiliation": ["UNIVERSIDAD DE ANTIOQUIA, CO"]}), str(codes))
    assert df["Country"].iloc[0] == "COLOMBIA"
