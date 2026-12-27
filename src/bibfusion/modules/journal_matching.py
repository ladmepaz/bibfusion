"""Finds the Scimago journal of a name, an abbreviation or an ISSN."""

import hashlib
import re
import unicodedata

import pandas as pd
from rapidfuzz import fuzz, process

FUZZY_CUTOFF = 92
# Words that abbreviations leave out: 'J BUS ETHICS' is 'JOURNAL OF BUSINESS ETHICS'
_SKIPPED = set("A AN AND AS AT BY DE DEL DER DES DI DU E ET FOR FROM FUR IN LA LE ON OF THE TO UND Y".split())
_MIN_PREFIX_WORDS = 3  # 'ADV SCI' could be many journals


def normalize_name(text):
    """Upper case, without accents, punctuation or initial THE, and with AND for '&'."""
    if not isinstance(text, str):
        return ""
    text = "".join(c for c in unicodedata.normalize("NFKD", text) if not unicodedata.combining(c)).upper()
    text = re.sub(r"['’`]", "", text.replace("&", " AND "))
    text = " ".join(re.findall(r"[^\W_]+", text))
    return "" if text in ("NAN", "NONE") else text.removeprefix("THE ")


def normalize_issn(value):
    """'1234-567x' -> '1234567X', or '' if it is not an ISSN. Leading zeros lost in a spreadsheet come back."""
    if value is None or pd.isna(value):
        return ""
    text = re.sub(r"\.0$", "", str(value).strip().upper()).replace("-", "")
    return text.zfill(8) if re.fullmatch(r"\d{4,7}[\dX]", text) else ""


def _issns(values):
    if isinstance(values, (list, tuple)):
        parts = values
    else:
        parts = re.split(r"[;,\s]+", str(values)) if values is not None and not pd.isna(values) else []
    return [i for i in map(normalize_issn, parts) if i]


def _short_words(name):
    # An abbreviation may start a word with DES or LA: only the usual connectors are left out
    return [w for w in name.split() if w not in ("OF", "AND", "THE", "FOR", "IN", "ON")]


def _words(name):
    return [w for w in name.split() if w not in _SKIPPED]


def _abbreviates(short, words):
    """Each word of the abbreviation starts the word of the title in the same place."""
    return len(short) == len(words) and all(w.startswith(s) for s, w in zip(short, words))


def _same_words(a, b):
    """Only spelling differences: neither CONSULTING / COUNSELING nor SERIES A / SERIES B."""
    a, b = a.split(), b.split()
    return len(a) == len(b) and all(
        x == y or (x[0] == y[0] and min(len(x), len(y)) > 3 and x.isalpha() and y.isalpha() and fuzz.ratio(x, y) >= 90)
        for x, y in zip(a, b)
    )


class JournalIndex:
    """
    Journals of a Scimago table, one per Sourceid.

    `find` tries, in this order: abbreviation, title, ISSN, abbreviation by word prefixes and
    similar title. A value that fits several journals is not used.
    """

    def __init__(self, scimago):
        table = scimago.reindex(columns=["Sourceid", "Title", "Issn", "eIssn", "journal_abbr"]).drop_duplicates()
        if "Sourceid" not in scimago.columns:
            table["Sourceid"] = table["Title"]
        self.journals = table.groupby("Sourceid", sort=False).first()  # first value that is not empty
        self._names = {sid: normalize_name(t) for sid, t in self.journals["Title"].items()}
        self._cache = {}

        issns, titles, abbreviations, self._by_shape = {}, {}, {}, {}
        for sid, title, issn, eissn, abbr in self.journals.itertuples():
            for value in (issn, eissn):
                if value := normalize_issn(value):
                    issns.setdefault(value, set()).add(sid)
            name = self._names[sid]
            titles.setdefault(name, set()).add(sid)
            # 'SUSTAINABILITY (SWITZERLAND)' is also 'SUSTAINABILITY'
            titles.setdefault(normalize_name(re.sub(r"\([^)]*\)\s*$", "", str(title))), set()).add(sid)
            if abbr := normalize_name(abbr):
                abbreviations.setdefault(abbr, set()).add(sid)
            if words := _words(name):
                self._by_shape.setdefault((len(words), words[0][0], words[-1][0]), []).append((words, sid))
        self._by_issn = {k: s.copy().pop() for k, s in issns.items() if len(s) == 1}
        self._by_title = {k: sid for k, s in titles.items() if k and (sid := self._exact_title(k, s)) is not None}
        self._by_abbreviation = {
            k: sid for k, s in abbreviations.items() if (sid := self._real_owner(k, s)) is not None
        }
        self._titles = list(self._by_title)

    def _exact_title(self, name, sids):
        exact = [s for s in sids if self._names[s] == name] or list(sids)
        return exact[0] if len(exact) == 1 else None

    def _real_owner(self, abbreviation, sids):
        """Scimago tables give 'LECT NOTES COMPUT SC' to other journals too: keep the one it abbreviates."""
        if len(sids) == 1:
            return next(iter(sids))
        short = _short_words(abbreviation)
        fit = [s for s in sids if _abbreviates(short, _words(self._names[s])[:len(short)])]
        return fit[0] if len(fit) == 1 else None

    def find(self, title=None, abbreviation=None, issn=None, issn_first=False):
        """(Sourceid, how it was found), or (None, 'not found')."""
        title, abbreviation = normalize_name(title), normalize_name(abbreviation)
        issns = tuple(_issns(issn))
        key = (title, abbreviation, issns, issn_first)
        if key not in self._cache:
            self._cache[key] = self._find(*key)
        return self._cache[key]

    def _find(self, title, abbreviation, issns, issn_first):
        by_issn = next((self._by_issn[i] for i in issns if i in self._by_issn), None)
        if issn_first and by_issn is not None:
            return by_issn, "issn"
        if abbreviation in self._by_abbreviation:
            return self._by_abbreviation[abbreviation], "abbreviation"
        for name in (title, abbreviation):
            if name in self._by_title:
                return self._by_title[name], "title"
        if title in self._by_abbreviation:
            return self._by_abbreviation[title], "abbreviation"
        if by_issn is not None:
            return by_issn, "issn"
        for name in (abbreviation, title):
            if (sid := self._by_prefixes(name)) is not None:
                return sid, "abbreviation prefixes"
        if title:
            for name, _, _ in process.extract(title, self._titles, scorer=fuzz.ratio, score_cutoff=FUZZY_CUTOFF, limit=3):
                if _same_words(title, name):
                    return self._by_title[name], "similar title"
        return None, "not found"

    def _by_prefixes(self, name):
        short = _short_words(name)
        if len(short) < _MIN_PREFIX_WORDS:
            return None
        candidates = self._by_shape.get((len(short), short[0][0], short[-1][0]), [])
        found = [sid for words, sid in candidates if _abbreviates(short, words)]
        return found[0] if len(found) == 1 else None

    def label(self, sid, name=None):
        """Short name for the SR: the abbreviation, or else the title of Scimago, or else the name given."""
        if sid is None:
            return normalize_name(name)
        abbreviation = self.journals.at[sid, "journal_abbr"]
        if isinstance(abbreviation, str) and abbreviation.strip():
            return abbreviation.strip().replace(".", "")
        return self._names[sid]


_last = (None, None)


def get_index(scimago):
    """Index of this table, built only once for the steps of a run."""
    global _last
    if isinstance(scimago, JournalIndex):
        return scimago
    if _last[0] is not scimago:
        _last = (scimago, JournalIndex(scimago))
    return _last[1]


def provisional_id(name):
    """Id of a journal that is not in Scimago: negative, and always the same for the same name."""
    return -int(hashlib.sha256(normalize_name(name).encode()).hexdigest()[:12], 16)


def complete_journal_abbr(scimagodb, journal):
    """Fill the empty 'journal_abbr' of scimagodb with the short name that the Journal table has."""
    names = journal.set_index("journal_id")["source_title"]
    return scimagodb.assign(journal_abbr=scimagodb["journal_abbr"].fillna(scimagodb["journal_id"].map(names)))


def journals_to_review(aggregated, scimago):
    """Journals of the run that Scimago does not have, or has without abbreviation, the most cited first."""
    index = get_index(scimago)
    abbreviations = index.journals["journal_abbr"]
    abbreviations = {int(sid): abbr for sid, abbr in abbreviations.items()}
    review = aggregated.assign(
        works=aggregated["SR"].str.count("; ") + 1,
        reason=[
            "NOT IN SCIMAGO" if sid < 0 else "NO ABBREVIATION" if pd.isna(abbreviations.get(sid)) else ""
            for sid in aggregated["Sourceid"]
        ],
    )
    columns = ["Sourceid", "journal", "source_title", "issn", "eissn", "works", "reason"]
    return review.loc[review["reason"] != "", columns].sort_values("works", ascending=False, kind="stable")
