"""Issues 53 and 40: journals without abbreviation, wrong matches and works lost in the journal tables."""
import pandas as pd
import pytest

from bibfusion.modules import (
    aggregate_sr_and_attach_scimago_ids,
    fill_missing_issn_eissn_with_scimago,
    fill_source_title_from_scimago,
    resolve_duplicate_sourceids,
)
from bibfusion.modules.extract_journal import extract_journal
from bibfusion.modules.get_openalex_data import extract_work_info
from bibfusion.modules.journal_matching import (
    JournalIndex, complete_journal_abbr, journals_to_review, normalize_issn, provisional_id)

OPEN_INNOVATION = "JOURNAL OF OPEN INNOVATION: TECHNOLOGY, MARKET, AND COMPLEXITY"


@pytest.fixture
def scimago():
    rows = [
        (1, OPEN_INNOVATION, "21998531", None, None),
        (2, "JOURNAL OF ENTREPRENEURSHIP IN EMERGING ECONOMIES", "20534604", "20534612", None),
        (3, "BIOINFORMATICS", "13674811", "13674803", "LECT NOTES COMPUT SC"),
        (4, "LECTURE NOTES IN COMPUTER SCIENCE (INCLUDING SUBSERIES)", "03029743", "16113349", "LECT NOTES COMPUT SC"),
        (5, "SUSTAINABILITY (SWITZERLAND)", "20711050", None, "SUSTAINABILITY"),
        (6, "JOURNAL OF PHYSICS SERIES A", "-", None, "J PHYS A"),
        (7, "JOURNAL OF PHYSICS SERIES B", "-", None, "J PHYS B"),
        (8, "JOURNAL OF COUNSELING PSYCHOLOGY", "00220167", None, "J COUNS PSYCHOL"),
        (9, "RESEARCH POLICY", "00487333", None, "RES POLICY"),
        (10, "ANNALS", "11111111", None, None),
        (11, "ANNALS", "22222222", None, None),
        (12, "SMALL BUSINESS ECONOMICS", "0921898X", None, "SMALL BUS ECON"),
    ]
    df = pd.DataFrame(rows, columns=["Sourceid", "Title", "Issn", "eIssn", "journal_abbr"])
    return pd.concat([df.assign(year=y) for y in (2019, 2020)], ignore_index=True)


@pytest.mark.parametrize("query, expected", [
    ({"title": "Journal of Open Innovation Technology Market & Complexity"}, 1),
    ({"title": "J. ENTREP. EMERG. ECON."}, 2),
    ({"abbreviation": "LECT NOTES COMPUT SC"}, 4),
    ({"title": "Sustainability"}, 5),
    ({"issn": "0048-7333"}, 9),
    ({"issn": "487333"}, 9),
    ({"issn": "0921-898x"}, 12),
    ({"title": "The Research Policy"}, 9),
    ({"title": "Jounal of Counseling Psychology"}, 8),
    ({"title": "Journal of Consulting Psychology"}, None),
    ({"title": "Journal of Physics Series C"}, None),
    ({"title": "Annals"}, None),
    ({"title": "Annals", "issn": "22222222"}, 11),
    ({"issn": "-"}, None),
    ({"title": None, "abbreviation": float("nan")}, None),
])
def test_find(scimago, query, expected):
    assert JournalIndex(scimago).find(**query)[0] == expected


@pytest.mark.parametrize("value, expected", [
    (487333.0, "00487333"), ("0921-898X", "0921898X"), ("-", ""), (None, ""), ("1999", ""), (pd.NA, "")])
def test_issn(value, expected):
    assert normalize_issn(value) == expected


def test_scopus_references_are_only_blank_without_journal(scimago):
    before = scimago.copy()
    df = pd.DataFrame({
        "journal": ["Research Policy", OPEN_INNOVATION.title(), "Some Book", None, "Old name"],
        "source_issn": [None, None, None, None, "0048-7333; 1873-7625"],
    }, index=[3, 4, 5, 6, 7])
    result = fill_source_title_from_scimago(df, scimago)
    assert list(result["source_title"]) == [
        "RES POLICY", "JOURNAL OF OPEN INNOVATION TECHNOLOGY MARKET AND COMPLEXITY", "SOME BOOK", "", "RES POLICY"]
    pd.testing.assert_frame_equal(scimago, before)


def test_the_issn_of_openalex_is_kept():
    work = {"primary_location": {"source": {"display_name": "X", "issn": ["0048-7333", "1873-7625"]}}}
    assert extract_work_info(work)["source_issn"] == "0048-7333; 1873-7625"
    assert extract_work_info({"primary_location": {"source": {"issn": None}}})["source_issn"] is None


def works(**values):
    return pd.DataFrame([{"SR": "S1", "journal": pd.NA, "source_title": pd.NA, "issn": pd.NA, "eissn": pd.NA, **v}
                         for v in values.values()])


def test_no_work_with_a_journal_is_lost(scimago):
    df = works(a={"SR": "A", "source_title": "RES POLICY"}, b={"SR": "B", "source_title": "SOME BOOK"},
               c={"SR": "C", "journal": "RESEARCH POLICY", "issn": "00487333"}, d={"SR": "D"})
    result = aggregate_sr_and_attach_scimago_ids(df, scimago).set_index("SR")["Sourceid"]
    assert result.to_dict() == {"A": 9, "B": provisional_id("Some book"), "C": 9}
    assert result["B"] < 0

    journal, sr = resolve_duplicate_sourceids(aggregate_sr_and_attach_scimago_ids(df, scimago))
    assert sorted(sr["SR"]) == ["A", "B", "C"]
    assert len(journal) == 2


def test_a_work_without_journal_gets_no_issn(scimago):
    df = works(a={}, b={"source_title": "RES POLICY"}, c={"source_title": "RES POLICY", "issn": "99999999"})
    result = fill_missing_issn_eissn_with_scimago(df, scimago)
    assert list(result["issn"].fillna("")) == ["", "00487333", "99999999"]
    assert list(result.columns) == list(df.columns)


def test_missing_abbreviations_are_completed_and_listed(scimago):
    df = works(a={"SR": "A", "source_title": "J ENTREP EMERG ECON"}, b={"SR": "B", "source_title": "SOME BOOK"},
               c={"SR": "C", "source_title": "RES POLICY"})
    aggregated = aggregate_sr_and_attach_scimago_ids(df, scimago)
    review = journals_to_review(aggregated, scimago)
    assert dict(zip(review["source_title"], review["reason"])) == {
        "J ENTREP EMERG ECON": "NO ABBREVIATION", "SOME BOOK": "NOT IN SCIMAGO"}

    journal, _ = resolve_duplicate_sourceids(aggregated)
    db = pd.DataFrame({"journal_id": [2, 9], "journal_abbr": [None, "RES POLICY"]})
    assert list(complete_journal_abbr(db, journal)["journal_abbr"]) == ["J ENTREP EMERG ECON", "RES POLICY"]


@pytest.mark.parametrize("ref, journal, abbreviation", [
    (f"FERRI L., SPANO R., EXPLORING THE INTENTION OF STUDENTS IN ITALY, {OPEN_INNOVATION}, 4, 3, (2018)",
     OPEN_INNOVATION, "JOURNAL OF OPEN INNOVATION TECHNOLOGY MARKET AND COMPLEXITY"),
    ("EL-BASSIOUNY N., THE RELATIONSHIP, J. ENTREP. EMERG. ECON., 13, 5, PP. 1033-1056, (2020)",
     "J. ENTREP. EMERG. ECON.", "JOURNAL OF ENTREPRENEURSHIP IN EMERGING ECONOMIES"),
    ("LEE A., A TITLE, SOME BOOK", "SOME BOOK", "SOME BOOK"),
    (None, "", ""),
])
def test_journal_of_a_scopus_reference(scimago, ref, journal, abbreviation):
    df = pd.DataFrame({"CR_ref_modified": [ref]})
    assert list(extract_journal(df)["journal"]) == [journal]
    with_scimago = extract_journal(df, scimago)
    assert with_scimago[["journal", "journal_abbr"]].iloc[0].tolist() == [journal, abbreviation]
