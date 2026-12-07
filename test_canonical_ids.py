import pandas as pd

from bibfusion.modules import canonical_ids as ci


def _refs(art, cit):
    _, out, *_ = ci.canonicalize(art, cit, {})
    return set(out["SR_ref"])


def test_reglas():
    assert ci.autoprueba()


def test_issue_84_hills():
    art = pd.DataFrame({"SR": ["C A, 2024, J"], "ismainarticle": ["True"], "title": ["x"]})
    cit = pd.DataFrame({"SR": ["C A, 2024, J"] * 2,
                        "SR_ref": ["HILLS G, 2008, J SMALL BUS MANAGE", "HILLS GE, 2008, J SMALL BUS MANAGE"]})
    assert _refs(art, cit) == {"HILLS GE, 2008, J SMALL BUS MANAGE"}


def test_issue_84_morris_con_titulo():
    titulo = "The entrepreneurial marketing construct"
    srs = ["MORRIS M, 2002", "MORRIS MH, 2002, J MARKET THEORY PRAC"]
    art = pd.DataFrame({"SR": ["C A, 2024, J"] + srs, "ismainarticle": ["True", "False", "False"],
                        "title": ["x", titulo, titulo]})
    cit = pd.DataFrame({"SR": ["C A, 2024, J"] * 2, "SR_ref": srs})
    assert _refs(art, cit) == {"MORRIS MH, 2002, J MARKET THEORY PRAC"}


def test_issue_84_morris_sin_evidencia_no_se_une():
    art = pd.DataFrame({"SR": ["C A, 2024, J"], "ismainarticle": ["True"], "title": ["x"]})
    cit = pd.DataFrame({"SR": ["C A, 2024, J"] * 2,
                        "SR_ref": ["MORRIS M, 2002", "MORRIS MH, 2002, J MARKET THEORY PRAC"]})
    assert len(_refs(art, cit)) == 2
