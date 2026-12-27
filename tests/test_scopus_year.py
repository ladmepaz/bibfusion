import pandas as pd

from bibfusion.modules import scopus_csv_to_df

SCIMAGO = pd.DataFrame({"Title": ["BMC Medical Education"], "journal_abbr": ["BMC MED EDUC"]})
FILAS = "Chan K.,\"Chan, Kim (1)\",Title A,2025,BMC Medical Education\n"


def _leer(tmp_path, extra=""):
    p = tmp_path / "scopus.csv"
    p.write_text("Authors,Author full names,Title,Year,Source title\n" + FILAS + extra, encoding="utf-8")
    return scopus_csv_to_df(str(p), SCIMAGO)


def test_fila_vacia_no_altera_el_sr(tmp_path):
    esperado = list(_leer(tmp_path)["SR"])
    assert esperado == ["CHAN K, 2025, BMC MED EDUC"]
    assert list(_leer(tmp_path, ",,,,\n")["SR"]) == esperado


def test_anio_faltante_no_altera_los_demas_sr(tmp_path):
    sr = _leer(tmp_path, "Lee A.,\"Lee, Ana (2)\",Title B,,BMC Medical Education\n")["SR"]
    assert sr.iloc[0] == "CHAN K, 2025, BMC MED EDUC"
