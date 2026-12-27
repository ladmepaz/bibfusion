"""Affiliations of each author of the WoS articles and of their references: one author can have several."""

import re

import pandas as pd

from .author_names import to_upper_ascii
from .orcid_utils import compatible_names

WOS, OPENALEX, FLAT = 'wos_affiliations', 'openalex', 'affiliation_2'

EDGE_COLUMNS = [
    'SR', 'openalex_work_id', 'AuthorOrder', 'AuthorFullName', 'OpenAlexAuthorID',
    'AffiliationRaw', 'affiliation_rank', 'is_primary', 'source',
]


def wos_affiliations(names, institutions):
    """
    Institutions of OpenAlex as WoS writes them: '[FANG, YULIN] CITY UNIVERSITY OF HONG KONG, HK; ...'.
    `institutions` has the texts of each author, in the order of `names`.
    """
    return '; '.join(
        f"[{name}] {place.replace('[', '(').replace(']', ')')}"
        for name, places in zip(names, institutions) for place in places
    )


def institution_texts(work):
    """Institutions of each author of an OpenAlex work: [['CITY UNIVERSITY OF HONG KONG, HK'], [], ...]."""
    return [
        [
            to_upper_ascii(f"{i['display_name']}, {i['country_code']}" if i.get('country_code') else i['display_name'])
            for i in authorship.get('institutions') or [] if i.get('display_name')
        ]
        for authorship in work.get('authorships') or [] if (authorship.get('author') or {}).get('display_name')
    ]


def _text(value):
    return value.strip() if isinstance(value, str) else ''


def _key(name):
    return ' '.join(name.replace(',', ' ').lower().split())


def _blocks(affiliations):
    """[(author, affiliation)] of '[LAST, FIRST; LAST, FIRST] AFFILIATION; [LAST, FIRST] ...'."""
    return [
        (name.strip(), place.strip().rstrip(';').strip())
        for names, place in re.findall(r'\[([^\]]+)\]\s*([^\[]*)', _text(affiliations))
        for name in names.split(';') if name.strip()
    ]


def _of_author(name, blocks):
    exact = [place for author, place in blocks if _key(author) == _key(name)]
    if not exact:
        # Otherwise, the only name that can be the same person: 'FANG, Y' for 'FANG, YULIN'
        similar = [(author, place) for author, place in blocks if compatible_names(name, author)]
        if len({author for author, _ in similar}) == 1:
            exact = [place for _, place in similar]
    return [place for place in dict.fromkeys(exact) if place]


def affiliations_of_author(name, article, authors):
    """
    (affiliations, source) of one author. `article` is a row of wos_df_3 and `authors` its number of authors.

    WoS goes first, then OpenAlex. The lists that do not say whose each affiliation is are only used
    for a single author: in the WoS file of the tests, giving them by position to as many authors as
    affiliations is wrong in one of three articles.
    """
    is_reference = str(article.get('ismainarticle')).upper() == 'FALSE'
    wos = _text(article.get('affiliations'))
    for text, source in ((wos, OPENALEX if is_reference else WOS), (article.get('affiliations_openalex'), OPENALEX)):
        found = _of_author(name, _blocks(text))
        if found:
            return found, source
    if authors == 1:
        for text, source in ((wos, WOS), (_text(article.get('affiliation_2')), FLAT)):
            places = [p.strip() for p in text.split(';') if p.strip()]
            if places and '[' not in text:
                return list(dict.fromkeys(places)), source
    return [], ''


def build_author_affiliation_edges(wos_author_raw: pd.DataFrame, wos_df_3: pd.DataFrame) -> pd.DataFrame:
    """
    One row per author and affiliation, with its position ('affiliation_rank'), whether it is the
    first one ('is_primary') and where it comes from ('source': wos_affiliations, openalex or
    affiliation_2). Authors without a known affiliation have no row.
    """
    articles = {}
    for article in wos_df_3.to_dict('records'):
        articles.setdefault(article['SR'], []).append(article)
    sizes = wos_author_raw.groupby('SR')['AuthorOrder'].max()

    rows = []
    for author in wos_author_raw.to_dict('records'):
        for article in articles.get(author['SR'], []):
            places, source = affiliations_of_author(author['AuthorFullName'], article, sizes[author['SR']])
            if places:
                break
        else:
            continue
        for rank, place in enumerate(places, 1):
            rows.append({
                **{c: author.get(c) for c in EDGE_COLUMNS[:5]},
                'AffiliationRaw': place, 'affiliation_rank': rank, 'is_primary': rank == 1, 'source': source,
            })
    return pd.DataFrame(rows, columns=EDGE_COLUMNS)
