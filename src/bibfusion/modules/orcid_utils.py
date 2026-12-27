import re
import unicodedata

import pandas as pd

NO_ORCID = 'NO ORCID'

_ORCID_RE = re.compile(r'(?<!\d)\d{4}-\d{4}-\d{4}-\d{3}[\dX](?![\dX])')


def extract_orcid(value) -> str:
    """Returns the bare ORCID found in value (URL or ID, X in any case), or '' if there is none."""
    if not isinstance(value, str):
        return ''
    match = _ORCID_RE.search(value.upper())
    return match.group(0) if match else ''


def split_aligned(value) -> list:
    """Splits a ';'-separated list keeping the empty slots, so position i is always author i."""
    if not isinstance(value, str) or not value.strip():
        return []
    return [part.strip() for part in value.split(';')]


def join_aligned(values) -> str:
    """Joins a list keeping an empty slot for each missing value. Returns '' if all are missing."""
    parts = ['' if v is None else str(v).strip() for v in values]
    return '; '.join(parts) if any(parts) else ''


def name_key(name) -> str:
    """Name without accents, case, punctuation or word order: 'Pérez, Ana' and 'ANA PEREZ' match."""
    return ' '.join(sorted(_name_tokens(name)))


def is_full_name(name) -> bool:
    """True if the name has at least two complete words, that is, more than surname and initials."""
    return sum(len(token) > 1 for token in _name_tokens(name)) >= 2


def match_orcids_by_name(names, orcid_field) -> list:
    """
    Assigns the ORCIDs of a WoS 'OI' field ("Surname, Name/ORCID; ...") to a list of authors.

    WoS only lists the authors that have an ORCID and not always in author order, so each one
    is assigned by name: first the identical name, then same surname and compatible given names.
    An entry that fits no author, or fits several, is not assigned.

    Lists without names (the ones coming from OpenAlex) have one slot per author and are
    assigned by position.
    """
    result = [''] * len(names)
    entries = split_aligned(orcid_field)

    # A name wrapped over two lines in the WoS file arrives split: 'SURNAME,; NAME/ORCID'
    named, wrapped = [], []
    for entry in entries:
        person, sep, _ = entry.rpartition('/')
        if not sep:
            wrapped.append(entry)
        elif '://' not in entry and person.strip():
            named.append((' '.join(wrapped + [person]).strip(), extract_orcid(entry)))
            wrapped = []

    if not named:
        for i, entry in enumerate(entries[:len(names)]):
            result[i] = extract_orcid(entry)
        return result

    pending = []
    for person, orcid in named:
        if not orcid or orcid in result:
            continue
        exact = [i for i, name in enumerate(names) if name_key(name) == name_key(person)]
        if len(exact) == 1:
            if not result[exact[0]]:
                result[exact[0]] = orcid
        elif not exact:
            pending.append((person, orcid))

    for person, orcid in pending:
        if orcid in result:
            continue
        similar = [i for i, name in enumerate(names) if compatible_names(name, person)]
        if len(similar) == 1 and not result[similar[0]]:
            result[similar[0]] = orcid
    return result


def fill_missing_orcid(df: pd.DataFrame) -> pd.Series:
    """
    Returns the 'Orcid' column, filling the missing values with the ORCID the same author has in
    another row. It is the same author if the OpenAlex ID matches, or if both the AuthorName and
    the full name match and the OpenAlex IDs do not contradict it. An abbreviated name is not
    enough ('WANG Y.' can be many people), and nothing is filled if there are several candidates.
    """
    orcid = df['Orcid'].apply(extract_orcid)
    if 'OpenAlexAuthorID' in df.columns:
        oa = df['OpenAlexAuthorID'].apply(lambda v: v.strip() if isinstance(v, str) else '')
    else:
        oa = pd.Series('', index=df.index)
    names = [
        (short, name_key(full)) if is_full_name(full) else None
        for short, full in zip(df['AuthorName'], df['AuthorFullName'])
    ]

    orcids_by_oa, orcids_by_name, oa_by_name = {}, {}, {}
    for o, a, n in zip(orcid, oa, names):
        if not o:
            continue
        if a:
            orcids_by_oa.setdefault(a, set()).add(o)
        if n:
            orcids_by_name.setdefault(n, set()).add(o)
            if a:
                oa_by_name.setdefault(n, set()).add(a)

    filled = []
    for o, a, n in zip(orcid, oa, names):
        if not o:
            candidates = orcids_by_oa.get(a, set()) if a else set()
            if not candidates and n:
                known = oa_by_name.get(n, set())
                if not a or not known or a in known:
                    candidates = orcids_by_name.get(n, set())
            o = next(iter(candidates)) if len(candidates) == 1 else NO_ORCID
        filled.append(o)
    return pd.Series(filled, index=df.index, dtype=object)


def _normalize(text) -> str:
    text = unicodedata.normalize('NFKD', text if isinstance(text, str) else '')
    text = ''.join(ch for ch in text if not unicodedata.combining(ch)).upper()
    return re.sub(r"['’`]", '', text)


def _name_tokens(name) -> list:
    return re.findall(r'[^\W\d_]+', _normalize(name))


def compatible_names(name_a, name_b) -> bool:
    """Same surname ('Surname, Names') and given names where one can abbreviate the other."""
    if ',' not in str(name_a) or ',' not in str(name_b):
        return False
    surname_a, given_a = str(name_a).split(',', 1)
    surname_b, given_b = str(name_b).split(',', 1)
    if _name_tokens(surname_a) != _name_tokens(surname_b):
        return False
    given_a, given_b = _name_tokens(given_a), _name_tokens(given_b)
    if not given_a or not given_b:
        return False
    return all(a.startswith(b) or b.startswith(a) for a, b in zip(given_a, given_b))
