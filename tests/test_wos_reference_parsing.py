"""Issue 36: the source title of a reference must not be a year, a page or the number of a report."""
import pandas as pd
import pytest

from bibfusion.modules import get_wos_references
from bibfusion.modules.get_wos_references import parse_wos_reference


@pytest.mark.parametrize("cr, authors, year, source_title, flag", [
    ("KNIGHT GA, 2004, J INT BUS STUD, V35, P124, DOI 10.1057/X", "KNIGHT GA", "2004", "J INT BUS STUD", None),
    ("[ANONYMOUS], 1755, ESSAY NATURE COMMERC", "ANONYMOUS", "1755", "ESSAY NATURE COMMERC", None),
    ("KAK YOON, 2007, [ADVERTISING RESEARCH, 광고연구], V75, P163", "KAK YOON", "2007", "ADVERTISING RESEARCH",
     "BRACKETS_CLEANED"),
    ("[ LI YANNI], 2019, [, SCIENCE OF SCIENCE], V1", "LI YANNI", "2019", "SCIENCE OF SCIENCE", "BRACKETS_CLEANED"),
    ("LEE A, 2001, [BROKEN TITLE, V3", "LEE A", "2001", "BROKEN TITLE", "BRACKETS_CLEANED"),
    ("CHAPOTO A., 2013, 01286 IFPRI", "CHAPOTO A", "2013", "IFPRI", "IDENTIFIER_REMOVED"),
    ("DELEUZE G., 1980, 1000 PLATEAUS CAPITA", "DELEUZE G", "1980", "1000 PLATEAUS CAPITA", None),
    ("GUNDAY G, 2008, 2008 IEEE INTERNATIONAL CONFER", "GUNDAY G", "2008", "2008 IEEE INTERNATIONAL CONFER", None),
    ("LEE A, 2008, 21 CENTURY", "LEE A", "2008", "21 CENTURY", None),
    ("1990, FED REG, V55, P9210", "ANONYMOUS", "1990", "FED REG", None),
    (", 2006, [, MANAGEMENT WORLD], P104", "ANONYMOUS", "2006", "MANAGEMENT WORLD", "BRACKETS_CLEANED"),
    ("[ANONYMOUS], WORLD 2013 ICT FACTS", "ANONYMOUS", "2013", "WORLD 2013 ICT FACTS", None),
    ("ALI ZURAINA, E-J CHEM, DOI [10.2139/SSRN.2009, 10.1155/2010/1]", "ALI ZURAINA", None, "E-J CHEM", None),
    ("LEE A,, 2019, J TEST", "LEE A", "2019", "J TEST", None),
    ("LEE A, 2019, V13, P4", "LEE A", "2019", None, "NO_TITLE"),
    ("LEE A, 2019, DOI 10.1/2009", "LEE A", "2019", None, "NO_TITLE"),
    ("VIETNAM WOMENS UNION", "VIETNAM WOMENS UNION", None, None, "NO_TITLE"),
    ("LEE A, 2006, ECONOMIST       0311", "LEE A", "2006", "ECONOMIST", None),
    ("LEE A, 2019, VACCINE, V1", "LEE A", "2019", "VACCINE", None),
    ("LEE A, 2019, P2P NETW, V1", "LEE A", "2019", "P2P NETW", None),
])
def test_parse(cr, authors, year, source_title, flag):
    parsed = parse_wos_reference(cr)
    got = [None if pd.isna(parsed[k]) else parsed[k] for k in ("authors", "year", "source_title", "source_title_flag")]
    assert got == [authors, year, source_title, flag]


def _references(text):
    return get_wos_references(pd.DataFrame([{"SR": "S1", "source_title": "J", "references": text}]))


@pytest.mark.parametrize("text", [None, "", "[NO TITLE CAPTURED]", "[ANONYMOUS], [NO TITLE CAPTURED]"])
def test_a_reference_that_identifies_no_work_is_left_out(text):
    references, citation = _references(text)
    assert len(references) == len(citation) == 0


def test_reports_of_the_same_author_and_year_are_not_mixed():
    references, citation = _references("LEE A, 2002, 9109 NBER; LEE A, 2002, 8000 NBER")
    assert list(references["source_title"]) == ["NBER", "NBER"]
    assert list(citation["SR_ref"]) == list(references["SR_ref"]) == ["LEE A, 2002, 9109 NBER", "LEE A, 2002, 8000 NBER"]
