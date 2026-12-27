"""Issue 85: only real countries reach the country columns, never a piece of the affiliation."""
from pathlib import Path

import pandas as pd
import pytest

from bibfusion.modules import extract_countries
from bibfusion.modules.countries import DEFAULT_FILE, CountryFinder

COUNTRY_FILE = Path(__file__).parents[1] / "data" / "country.csv"


def test_package_includes_the_country_file():
    # pip installs only what is inside the package, so it has its own copy
    assert DEFAULT_FILE.read_bytes().splitlines() == COUNTRY_FILE.read_bytes().splitlines()
    affiliations = pd.DataFrame({"Affiliation": ["UNIV NACL COLOMBIA, MANIZALES, COLOMBIA"]})
    assert list(extract_countries(affiliations)["Country"]) == ["COLOMBIA"]


@pytest.fixture(scope="module")
def finder():
    return CountryFinder(COUNTRY_FILE)


@pytest.mark.parametrize("affiliation, expected", [
    ("UNIV NACL COLOMBIA, MANIZALES, COLOMBIA.", "COLOMBIA"),
    ("UNIVERSIDAD NACIONAL DE COLOMBIA", "COLOMBIA"),
    ("UNIVERSIDAD DE ANTIOQUIA, CO", "COLOMBIA"),
    ("UNIVERSIDAD NACIONAL", None),
    ("DEPARTMENT OF MARKETING", None),
    ("UNIVERSITAS SILIWANGI", None),
    ("UNIV UTARA MALAYSIA, SINTOK, KEDAH, 06010, MALAYSIA", "MALAYSIA"),
    ("MIT, CAMBRIDGE, MA 02139 USA.", "UNITED STATES OF AMERICA"),
    ("UNIV GEORGIA, ATHENS, GA 30602 USA", "UNITED STATES OF AMERICA"),
    ("GEORGIA SOUTHERN UNIVERSITY", None),
    ("TBILISI STATE UNIVERSITY, TBILISI, GEORGIA", "GEORGIA"),
    ("NEW JERSEY INSTITUTE OF TECHNOLOGY", None),
    ("UNIV NEW SOUTH WALES, SYDNEY, NSW, AUSTRALIA", "AUSTRALIA"),
    ("PORT MORESBY, PAPUA NEW GUINEA", "PAPUA NEW GUINEA"),
    ("UNIVERSIDADE DE LISBOA", None),
    ("WINDHOEK, NAMIBIA", "NAMIBIA"),
    ("NATL UNIV SINGAPORE, SINGAPORE, SINGAPORE", "SINGAPORE"),
    ("ISTANBUL UNIV, TÜRKIYE", "TURKEY"),
    ("SEOUL NATL UNIV, SOUTH KOREA", "KOREA (THE REPUBLIC OF)"),
    ("UNIV COCODY, COTE IVOIRE", "CÔTE D'IVOIRE"),
    ("", None), (None, None), (float("nan"), None),
])
def test_country_of_an_affiliation(finder, affiliation, expected):
    assert finder.find(affiliation) == expected


def test_countries_of_an_article(finder):
    assert finder.of_article("UNIV A, COLOMBIA; UNIV B, PERU; UNIVERSIDAD NACIONAL") == "COLOMBIA; PERU"
    assert finder.of_article("[LEE, CHINA; DIAZ, ANA] MIT, MA 02139 USA.; [X, Y] BELFAST, NORTH IRELAND.") == (
        "UNITED STATES; UNITED KINGDOM")
    assert finder.of_article("UNIVERSIDAD NACIONAL") == finder.of_article(None) == ""


def test_country_column_of_the_affiliation_table():
    df = pd.DataFrame({"Affiliation": ["A, HK; B, PERU; C, PERU", "UNIVERSIDAD DE LA NADA", "NO AFFILIATION", None]})
    assert list(extract_countries(df, str(COUNTRY_FILE))["Country"]) == [
        "HONG KONG; PERU", "NO COUNTRY", "NO COUNTRY", "NO COUNTRY"]
