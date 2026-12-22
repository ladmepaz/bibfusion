"""Issue 65: cada ORCID debe quedar en su autor."""
import pandas as pd
import pytest
import requests

from bibfusion.modules import (
    enrich_scopus_author_data,
    enrich_scopus_with_openalex_authors,
    enrich_wos_author_data,
    enrich_wos_with_openalex_authors,
    get_scopus_author_data,
    get_wos_author_data,
    unify_author_fullname_and_orcid,
)

A, B, X = "0000-0002-4139-7548", "0000-0001-1111-1111", "0000-0002-2222-222X"
URL = "https://orcid.org/"


def _scopus(orcid, author="PEREZ A.; GOMEZ B.; RUIZ C.", full="ANA PEREZ; BETO GOMEZ; CARLA RUIZ", sr="S1", **k):
    return {"SR": sr, "author": author, "author_full_names": full, "orcid": orcid, **k}


def _wos(orcid, full="Perez, Ana; Gomez, Beto; Ruiz, Carla", sr="W1", **k):
    return {"SR": sr, "author": full, "author_full_names": full, "orcid": orcid, **k}


def _orcids(df):
    return [o if o else "NO ORCID" for o in df["Orcid"]]


@pytest.mark.parametrize("hueco", ["NO ORCID", ""])
def test_scopus_autor_sin_orcid_no_corre_la_lista(hueco):
    df = get_scopus_author_data(pd.DataFrame([_scopus(f"{hueco}; {URL}{A}; {URL}{B}")]))
    assert _orcids(df) == ["NO ORCID", A, B]


def test_scopus_orcid_terminado_en_x():
    df = get_scopus_author_data(pd.DataFrame([_scopus(f"{URL}{X}; {URL}{A}; {URL}{B}")]))
    assert _orcids(df) == [X, A, B]


@pytest.mark.parametrize("oi, esperado", [
    (f"Gomez, Beto/{A}; Ruiz, Carla/{X}", ["NO ORCID", A, X]),
    (f"Ruiz, Carla/{A}; Perez, Ana/{B}", [B, "NO ORCID", A]),
    (f"PÉREZ, A./{A}", [A, "NO ORCID", "NO ORCID"]),
    (f"Otro, Autor/{A}", ["NO ORCID"] * 3),
    (f"Ruiz, Carla/{A}; Gomez,; Beto/{B}", ["NO ORCID", B, A]),
    (f"NO ORCID; {URL}{A}; {URL}{X}", ["NO ORCID", A, X]),
])
def test_wos_asigna_por_nombre(oi, esperado):
    assert _orcids(get_wos_author_data(pd.DataFrame([_wos(oi)]))) == esperado


def test_wos_nombre_ambiguo_no_se_asigna():
    df = get_wos_author_data(pd.DataFrame([_wos(f"Wang, Y/{A}", full="Wang, Yan; Wang, Yong")]))
    assert _orcids(df) == ["NO ORCID", "NO ORCID"]


@pytest.mark.parametrize("enrich", [enrich_scopus_author_data, enrich_wos_author_data])
def test_homonimos_no_comparten_orcid(enrich):
    raw = get_scopus_author_data(pd.DataFrame([
        _scopus(URL + A, "WANG Y.", "YAN WANG", "S1"),
        _scopus(None, "WANG Y.", "YONG WANG", "S2"),
        _scopus(None, "WANG Y.", "YAN WANG", "S3"),
        _scopus(None, "WANG Y.", "WANG Y.", "S4"),
    ]))
    enriched = enrich(raw)
    assert _orcids(enriched) == [A, "NO ORCID", A, "NO ORCID"]
    author, article_author, _ = unify_author_fullname_and_orcid(enriched)
    assert list(author.loc[author["Orcid"] == A, "AuthorFullName"]) == ["YAN WANG"]
    ids = article_author.set_index("SR")["AuthorID"]
    assert ids["S1"] == ids["S3"] != ids["S2"]


def test_completa_orcid_por_id_de_openalex_y_respeta_contradiccion():
    enriched = enrich_scopus_author_data(get_scopus_author_data(pd.DataFrame([
        _scopus(URL + A, "WANG Y.", "YAN WANG", "S1", author_id_openalex="https://openalex.org/A1"),
        _scopus(None, "WANG Y.", "Y. WANG", "S2", author_id_openalex="https://openalex.org/A1"),
        _scopus(None, "WANG Y.", "YAN WANG", "S3", author_id_openalex="https://openalex.org/A2"),
    ])))
    assert _orcids(enriched) == [A, A, "NO ORCID"]


def test_dos_orcid_con_el_mismo_nombre_se_conservan():
    raw = get_scopus_author_data(pd.DataFrame([
        _scopus(URL + A, "WANG Y.", "YAN WANG", "S1"),
        _scopus(URL + B, "WANG Y.", "YAN WANG", "S2"),
        _scopus(None, "WANG Y.", "YAN WANG", "S3"),
    ]))
    enriched = enrich_scopus_author_data(raw)
    assert _orcids(enriched) == [A, B, "NO ORCID"]
    author, _, _ = unify_author_fullname_and_orcid(enriched)
    assert sorted(author["Orcid"]) == sorted([A, B, "NO ORCID"])


def test_orcid_no_queda_en_autores_distintos():
    raw = get_scopus_author_data(pd.DataFrame([
        _scopus(f"; {URL}{A}; {URL}{B}", sr="S1", author_id_openalex="; O2; O3"),
        _scopus(URL + A, "GOMEZ B.", "BETO GOMEZ", "S2"),
        _scopus(None, "PEREZ A.", "ANA PEREZ", "S3"),
    ]))
    author, _, _ = unify_author_fullname_and_orcid(enrich_scopus_author_data(raw))
    con_orcid = author[author["Orcid"] != "NO ORCID"]
    assert dict(zip(con_orcid["Orcid"], con_orcid["AuthorFullName"])) == {A: "BETO GOMEZ", B: "CARLA RUIZ"}
    assert con_orcid["Orcid"].is_unique


@pytest.mark.parametrize("enrich, get", [
    (enrich_scopus_with_openalex_authors, get_scopus_author_data),
    (enrich_wos_with_openalex_authors, get_wos_author_data),
])
def test_openalex_sin_columna_orcid_y_con_huecos(monkeypatch, enrich, get):
    autores = [("Ana Perez", None, None), ("Beto Gomez", "https://openalex.org/A2", URL + A)]
    data = {"id": "W1", "authorships": [
        {"author": {"display_name": n, "id": i, "orcid": o}} for n, i, o in autores]}

    class Respuesta:
        def raise_for_status(self):
            pass

        def json(self):
            return data

    monkeypatch.setattr(requests.Session, "get", lambda *a, **k: Respuesta())
    df = pd.DataFrame([{"SR": "S1", "doi": "10.1/x", "author": "Perez, A.; Gomez, B.",
                        "author_full_names": "Perez, Ana; Gomez, Beto"}])
    df = get(enrich(df, sleep=0, API_KEY_OPENALEX="x"))
    assert _orcids(df) == ["NO ORCID", A]
    assert list(df["OpenAlexAuthorID"]) == ["", "https://openalex.org/A2"]
