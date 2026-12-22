import json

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


def _run(tmp_path, citantes):
    entrada, salida = tmp_path / "in", tmp_path / "out"
    entrada.mkdir()
    pd.DataFrame({"SR": ["C A, 2024, J"], "ismainarticle": ["True"], "title": ["x"]}).to_csv(
        entrada / "All_Articles.csv", index=False)
    pd.DataFrame({"SR": citantes, "SR_ref": ["HILLS GE, 2008, J SMALL BUS MANAGE"] * len(citantes)}).to_csv(
        entrada / "All_Citation.csv", index=False)
    ci.run(entrada, salida)
    resumen = json.loads((salida / "audit_issue84" / "resumen.json").read_text(encoding="utf-8"))
    return resumen["citas_descartadas_sin_citante"]


def test_avisa_citas_sin_citante(tmp_path, capsys):
    assert _run(tmp_path, ["C A, 2024, J", "Z Z, 2020, K"]) == {"citas": 1, "citantes": 1}
    out = capsys.readouterr().out
    assert "[AVISO] Se descartaron 1 citas" in out and "Z Z, 2020, K" in out


def test_no_avisa_si_no_hay_descartes(tmp_path, capsys):
    assert _run(tmp_path, ["C A, 2024, J"]) == {"citas": 0, "citantes": 0}
    assert "Se descartaron" not in capsys.readouterr().out
