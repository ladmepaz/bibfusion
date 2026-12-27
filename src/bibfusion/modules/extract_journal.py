import re

import pandas as pd

from .journal_matching import get_index

# Volume, issue, pages, year or DOI after the journal
_NOT_A_JOURNAL = re.compile(r"(?:\W*(?:VOL\.?|NO\.?|PP?\.?|ART\.?)?\s*[A-Z]?\d[\w.\-–]*\W*|\(?\d{4}\)?|DOI\b.*|)", re.IGNORECASE)


def extract_journal(df: pd.DataFrame, scimago=None) -> pd.DataFrame:
    """
    Add 'journal' to a DataFrame with 'CR_ref_modified' (authors, title, journal, volume..., separated by commas).

    With the Scimago table, the journal is the longest ending of the reference that Scimago knows, and
    'journal_abbr' is its short name. Without it, a name with commas ('...: TECHNOLOGY, MARKET, AND
    COMPLEXITY') is recognised because its last part starts with AND.
    """
    if 'CR_ref_modified' not in df.columns:
        raise ValueError("DataFrame must have a 'CR_ref_modified' column")
    index = get_index(scimago) if scimago is not None else None

    def find(ref):
        if not isinstance(ref, str) or ',' not in ref:
            return '', ''
        parts = [p.strip() for p in ref.split(',')]
        while len(parts) > 1 and _NOT_A_JOURNAL.fullmatch(parts[-1]):
            parts.pop()
        if len(parts) < 2:
            return '', ''
        start = len(parts) - 1
        if index:
            for first in range(max(1, len(parts) - 6), len(parts)):
                name = ', '.join(parts[first:])
                sid, how = index.find(name)
                if sid is not None and (how != 'similar title' or first == start):
                    return name, index.label(sid)
        if re.match(r'(?:AND|&)\s', parts[start], re.IGNORECASE):
            colon = [i for i in range(1, start) if ':' in parts[i]]
            start = colon[-1] if colon else max(1, start - 1)
        name = ', '.join(parts[start:])
        return name, index.label(None, name) if index else ''

    found = [find(ref) for ref in df['CR_ref_modified']]
    out = df.assign(journal=[name for name, _ in found])
    return out.assign(journal_abbr=[abbr for _, abbr in found]) if index else out
