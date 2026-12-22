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


def test_repetir_no_deja_auditoria_anterior(tmp_path):
    salida = tmp_path / "out"
    _run(tmp_path, ["C A, 2024, J", "Z Z, 2020, K"])
    assert (salida / "audit_issue84" / "citas_huerfanas.csv").exists()
    cit = tmp_path / "in" / "All_Citation.csv"
    pd.read_csv(cit).head(1).to_csv(cit, index=False)
    ci.run(tmp_path / "in", salida)
    assert not (salida / "audit_issue84" / "citas_huerfanas.csv").exists()


def test_tablas_copiadas_se_actualizan(tmp_path):
    entrada, salida = tmp_path / "in", tmp_path / "out"
    entrada.mkdir(), salida.mkdir()
    (salida / "All_Articles.csv").write_text("canonica")
    (entrada / "All_Articles.csv").write_text("cruda")
    for version in ("v1", "v2"):
        (entrada / "All_Authors.csv").write_text(version)
        assert ci.copy_unchanged_tables(entrada, salida) == ["All_Authors.csv"]
        assert (salida / "All_Authors.csv").read_text() == version
    assert (salida / "All_Articles.csv").read_text() == "canonica"
