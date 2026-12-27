"""Converts the author names of OpenAlex ('YULIN FANG') to the WoS format ('FANG, YULIN')."""

import re
import unicodedata

from .orcid_utils import is_full_name

_PARTICLES = {
    "AF", "AL", "AV", "DA", "DAS", "DE", "DEL", "DELLA", "DEN", "DER", "DI", "DO", "DOS", "DU", "EL", "LA",
    "LAS", "LE", "LOS", "SAN", "ST", "TEN", "TER", "VAN", "VANDEN", "VANDER", "VON", "ZU", "ZUR",
}
_SUFFIXES = {"JR", "SR", "II", "III", "IV"}
# WoS cites people as surname and initials: 'FANG YL', 'WIEDMANN K-P'
_CITED_PERSON = re.compile(r"^(\D*[^\W\d_]{2,}\D*?) ((?:[A-Z]-?){1,3})$")
_TO_ASCII = str.maketrans(
    {c: "-" for c in "‐‑‒–—−"} | {c: "'" for c in "’‘ʼ`´"}
    | {"Ø": "O", "ø": "o", "Æ": "AE", "æ": "ae", "Œ": "OE", "œ": "oe", "Ł": "L", "ł": "l", "Đ": "D", "đ": "d", "ı": "i"}
)


def to_upper_ascii(text):
    """Upper case without accents, and with plain hyphens and apostrophes."""
    if not isinstance(text, str):
        return text
    normalized = unicodedata.normalize("NFKD", text.translate(_TO_ASCII))
    return "".join(ch for ch in normalized if not unicodedata.combining(ch)).upper()


def cited_author_to_wos(cited):
    """'FANG YL' -> 'FANG, Y L'. Returns '' for institutions, anonymous works and anything unclear."""
    match = _CITED_PERSON.match(to_upper_ascii(cited).strip()) if isinstance(cited, str) else None
    if not match:
        return ""
    return f"{match.group(1).strip()}, {' '.join(match.group(2).replace('-', ''))}"


def _letters(text):
    return re.sub(r"[\W\d_]", "", to_upper_ascii(text))


def _split_by_known(tokens, known):
    """(surname, given names) cut where the known 'SURNAME, NAMES' says, or None if it is someone else."""
    surname, _, given = known.partition(",")
    surname, given = _letters(surname), _letters(given)
    if not surname or not given:
        return None
    for i in range(1, len(tokens)):
        first, last = tokens[:i], tokens[i:]
        for candidate, names in ((last, first), (first, last)):
            if _letters("".join(candidate)) == surname and _letters("".join(names))[:1] == given[0]:
                return candidate, names
    # Only the first of two surnames: 'JOSE CARLOS SANCHEZ GARCIA' cited as 'SANCHEZ, J C'
    for i in range(1, len(tokens) - 1):
        for j in range(i + 1, len(tokens)):
            if _letters("".join(tokens[i:j])) == surname and _letters(tokens[0])[:1] == given[0]:
                return tokens[i:], tokens[:i]
    return None


def openalex_name_to_wos(name, known=()):
    """
    'YULIN FANG' -> 'FANG, YULIN'.

    OpenAlex does not say where the surname starts. The names that WoS gives for the same work
    ('known', as 'SURNAME, NAMES') decide it when one of them, and only one, fits. Otherwise the
    surname is the last word and the particles before it (VAN DER, DE LA...).
    """
    name = " ".join(to_upper_ascii(name or "").replace(";", " ").split())
    if "," in name:
        return name
    tokens = name.split()
    suffix = []
    if len(tokens) > 2 and tokens[-1].rstrip(".") in _SUFFIXES:
        suffix = [tokens.pop()]
    if len(tokens) < 2:
        return name

    fits = [(k, cut) for k in known if (cut := _split_by_known(tokens, k))]
    if len(fits) == 1:
        surname, given = fits[0][1]
    else:
        start = len(tokens) - 1
        while start > 1 and tokens[start - 1] in _PARTICLES:
            start -= 1
        surname, given = tokens[start:], tokens[:start]
    return f"{' '.join(surname)}, {' '.join(given + suffix)}"


def openalex_names_to_wos(names, known=()):
    """
    Converts the authors of one work. An author that WoS already names in full keeps that name,
    which is the one its affiliations use.
    """
    known = [to_upper_ascii(k).strip() for k in known if k and "," in k]
    result = []
    for name in names:
        converted = openalex_name_to_wos(name, known)
        tokens = to_upper_ascii(name).split()
        same = [k for k in known if _split_by_known(tokens, k)]
        result.append(same[0] if len(same) == 1 and is_full_name(same[0]) else converted)
    return result
