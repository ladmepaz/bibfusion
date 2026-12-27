"""Recognises the country of an affiliation. Text that is not a known country is never returned."""

import re
import unicodedata
from functools import lru_cache
from pathlib import Path

import pandas as pd

DEFAULT_FILE = Path(__file__).resolve().parents[1] / "data" / "country.csv"

# Name in the country file -> other ways of writing it in WoS, Scopus and OpenAlex
_VARIANTS = {
    "UNITED STATES OF AMERICA": ["USA", "U S A", "UNITED STATES"],
    "UNITED KINGDOM": ["UK", "U K", "GREAT BRITAIN", "SCOTLAND", "WALES", "NORTH IRELAND", "NORTHERN IRELAND"],
    "CHINA": ["PEOPLES R CHINA", "PEOPLES REPUBLIC OF CHINA", "P R CHINA", "PR CHINA"],
    "UNITED ARAB EMIRATES": ["UAE", "U A E", "U ARAB EMIRATES", "U ARAB EMIR", "UNITED ARAB EMIR"],
    "KOREA (THE REPUBLIC OF)": ["SOUTH KOREA", "KOREA", "REPUBLIC OF KOREA"],
    "KOREA (THE DEMOCRATIC PEOPLE'S REPUBLIC OF)": ["NORTH KOREA"],
    "IRAN (ISLAMIC REPUBLIC OF)": ["IRAN"],
    "RUSSIAN FEDERATION": ["RUSSIA"],
    "VIET NAM": ["VIETNAM"],
    "TURKEY": ["TURKIYE"],
    "TAIWAN (PROVINCE OF CHINA)": ["TAIWAN"],
    "BRUNEI DARUSSALAM": ["BRUNEI"],
    "LAO PEOPLE'S DEMOCRATIC REPUBLIC": ["LAOS", "LAO"],
    "SYRIAN ARAB REPUBLIC": ["SYRIA"],
    "MOLDOVA (THE REPUBLIC OF)": ["MOLDOVA"],
    "REPUBLIC OF NORTH MACEDONIA": ["NORTH MACEDONIA", "MACEDONIA"],
    "CZECHIA": ["CZECH REPUBLIC"],
    "ESWATINI": ["SWAZILAND"],
    "COTE D'IVOIRE": ["COTE IVOIRE", "IVORY COAST"],
    "CABO VERDE": ["CAPE VERDE"],
    "BOSNIA AND HERZEGOVINA": ["BOSNIA HERCEG", "BOSNIA HERZEGOVINA"],
    "MACAO": ["MACAU"],
    "CONGO (THE DEMOCRATIC REPUBLIC OF THE)": ["DEM REP CONGO", "DEMOCRATIC REPUBLIC OF THE CONGO", "DR CONGO"],
    "CONGO": ["REP CONGO", "REPUBLIC OF THE CONGO"],
    "TRINIDAD AND TOBAGO": ["TRINIDAD TOBAGO"],
    "NETHERLANDS": ["THE NETHERLANDS", "HOLLAND"],
    "MYANMAR": ["BURMA"],
    "TIMOR-LESTE": ["EAST TIMOR"],
    "PALESTINE": ["PALESTINIAN TERRITORY", "STATE OF PALESTINE"],
}
# Short names used in the 'country' column of the articles
_SHORT = {
    "UNITED STATES OF AMERICA": "UNITED STATES", "ENGLAND": "UNITED KINGDOM", "VIET NAM": "VIETNAM",
    "KOREA (THE REPUBLIC OF)": "SOUTH KOREA", "KOREA (THE DEMOCRATIC PEOPLE'S REPUBLIC OF)": "NORTH KOREA",
    "IRAN (ISLAMIC REPUBLIC OF)": "IRAN", "RUSSIAN FEDERATION": "RUSSIA", "BRUNEI DARUSSALAM": "BRUNEI",
    "TAIWAN (PROVINCE OF CHINA)": "TAIWAN", "LAO PEOPLE'S DEMOCRATIC REPUBLIC": "LAOS",
    "SYRIAN ARAB REPUBLIC": "SYRIA", "MOLDOVA (THE REPUBLIC OF)": "MOLDOVA",
    "REPUBLIC OF NORTH MACEDONIA": "NORTH MACEDONIA", "CONGO (THE DEMOCRATIC REPUBLIC OF THE)": "DR CONGO",
}
# Places that contain the name of another country
_NOT_THAT_COUNTRY = re.compile(r"\bNEW (?:JERSEY|MEXICO|ENGLAND|SOUTH WALES)\b")


def _plain(text):
    text = unicodedata.normalize("NFKD", text if isinstance(text, str) else "")
    text = "".join(c for c in text if not unicodedata.combining(c)).upper()
    return " ".join(re.findall(r"[A-Z]+", re.sub(r"['’`]", "", text)))


class CountryFinder:
    def __init__(self, path):
        # keep_default_na: NA is the code of Namibia
        table = pd.read_csv(path, sep=";", dtype=str, keep_default_na=False)
        table.columns = [c.strip().lower() for c in table.columns]
        missing = {"name", "alpha-2", "alpha-3"} - set(table.columns)
        if missing:
            raise ValueError(f"The country file must have the columns name, alpha-2 and alpha-3. Missing: {missing}")

        self._names, self._codes, labels = {}, {}, {}
        for name, alpha2, alpha3 in table[["name", "alpha-2", "alpha-3"]].itertuples(index=False):
            label = name.strip().upper()
            labels[_plain(label)] = label
            for code in (_plain(alpha2), _plain(alpha3)):
                if code:
                    self._codes[code] = label
        for official, variants in _VARIANTS.items():
            label = labels.get(_plain(official), official)
            for variant in variants:
                self._names[_plain(variant)] = label
        self._names.update(labels)
        anywhere = sorted(self._names, key=len, reverse=True)
        self._anywhere = re.compile(rf"\b(?:{'|'.join(anywhere)})\b")

    def find(self, affiliation):
        """Country of one affiliation as written in the country file, or None."""
        if not isinstance(affiliation, str):
            return None
        parts = [p for p in map(_plain, affiliation.split(",")) if p]
        if not parts:
            return None
        # 'MIT, CAMBRIDGE, MA, USA' and, from OpenAlex, 'UNIVERSIDAD DE ANTIOQUIA, CO'
        if len(parts) > 1 and parts[-1] in self._codes:
            return self._codes[parts[-1]]
        for part in reversed(parts):
            if part in self._names:
                return self._names[part]
            if part == "GEORGIA":  # only on its own: it is also a state and the name of universities
                return part
        # 'CAMBRIDGE, MA 02139 USA', 'UNIVERSIDAD NACIONAL DE COLOMBIA'
        for part in reversed(parts):
            found = self._anywhere.findall(_NOT_THAT_COUNTRY.sub(" ", part))
            if found:
                return self._names[found[-1]]
        return None

    def of_article(self, affiliations):
        """
        Countries of the affiliations of an article, separated by '; ', with their short names.
        Affiliations without a known country are left out. Returns '' if there is none.
        """
        if not isinstance(affiliations, str):
            return ""
        # WoS: '[FANG, YULIN; SUN, HESHAN] UNIV, CHINA; ...'. The authors are not part of the affiliation
        blocks = re.sub(r"\[[^\]]*\]", " ", affiliations).split(";")
        found = [self.find(block) for block in blocks]
        return "; ".join(_SHORT.get(c, c) for c in found if c)


@lru_cache(maxsize=4)
def get_finder(path=None):
    """Finder for this country file, or for the one included in the package. None if there is no file."""
    path = Path(path) if path else DEFAULT_FILE
    return CountryFinder(path) if path.exists() else None
