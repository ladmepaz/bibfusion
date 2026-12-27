import datetime
import re

import pandas as pd

# Reasons to review a source title, in 'source_title_flag'
NO_TITLE = 'NO_TITLE'                      # the reference has no title, or what is there is not one
BRACKETS_CLEANED = 'BRACKETS_CLEANED'      # '[ADVERTISING RESEARCH, <Korean title>]'
IDENTIFIER_REMOVED = 'IDENTIFIER_REMOVED'  # '01286 IFPRI': number of a report or working paper

_NOT_A_TITLE = re.compile(r'(?:[VP]\d[\w.-]*|DOI\b.*|(?:ARTN|ARTICLE NO)\b.*|[\W\d_]*|NO TITLE CAPTURED)', re.IGNORECASE)
# Not an identifier: a year ('2012 IEEE INT C'), a short ordinal ('21 CENTURY') or '1000 PLATEAUS'
_IDENTIFIER = re.compile(r'(?!(?:1[5-9]|20)\d\d\s|100[01]\s)\d{3,}\s+(?=.*[^\W\d_]{2})')


def _split_reference(cr_ref):
    """Splits by commas, but not inside brackets: '[ADVERTISING RESEARCH, <Korean title>]' is one part."""
    parts, depth, part = [], 0, ''
    for ch in cr_ref:
        depth += (ch == '[') - (ch == ']')
        if ch == ',' and depth <= 0:
            parts.append(part.strip())
            part = ''
        else:
            part += ch
    if depth > 0:  # a bracket that never closes
        return [p.strip() for p in cr_ref.split(',')]
    return parts + [part.strip()]


def _is_year(text):
    return bool(re.fullmatch(r'\d{4}', text)) and 1400 <= int(text) <= datetime.date.today().year + 1


def _clean_author(author):
    author = re.sub(r'[.\[\]]', '', author).strip(' ,')
    return author if author and author != 'NO TITLE CAPTURED' else 'ANONYMOUS'


def _clean_source_title(raw):
    """(source title, title for the SR, reason to review it)"""
    title, flag = raw, pd.NA
    if '[' in title or ']' in title:
        pieces = [p.strip() for p in re.split(r'[\[\],]', title)]
        pieces = [p for p in pieces if p]
        # The transliterated or translated title, before the one in the original alphabet
        title = next((p for p in pieces if re.search('[A-Za-z]', p)), pieces[0] if pieces else '')
        flag = BRACKETS_CLEANED
    if _NOT_A_TITLE.fullmatch(title):
        return pd.NA, pd.NA, NO_TITLE
    # Newspapers carry the day after several spaces: 'ECONOMIST       0311'
    title, sr_title = re.sub(r'\s{2,}\d{4}$', '', title), title
    identifier = _IDENTIFIER.match(title)
    if identifier:
        # The SR keeps the number: it tells apart the reports of an author in the same year
        return title[identifier.end():], sr_title, IDENTIFIER_REMOVED
    return title, sr_title, flag


def parse_wos_reference(cr_ref):
    """
    Reads 'AUTHOR, YEAR, SOURCE, VOLUME, PAGE, DOI', where any part may be missing.

    Returns a dict with 'authors', 'year', 'source_title', 'source_title_flag' and 'sr_title'
    (the title used in the SR), or None if the reference identifies no work.
    """
    if not isinstance(cr_ref, str) or not cr_ref.strip():
        return None
    parts = _split_reference(cr_ref)
    if _is_year(parts[0]):  # without author: '1990, FED REG, V55, P9210'
        parts.insert(0, '')
    author, rest = _clean_author(parts[0]), [p for p in parts[1:] if p]

    year = rest.pop(0) if rest and _is_year(rest[0]) else pd.NA
    raw_title = rest[0] if rest else ''
    title, sr_title, flag = _clean_source_title(raw_title)
    if pd.isna(year):
        # 'WORLD 2013 ICT FACTS'. The DOI is not used: its numbers are often not the year
        in_title = re.search(r'\b(?:19|20)\d{2}\b', re.sub(r'\bDOI\b.*', '', raw_title))
        year = in_title.group(0) if in_title else pd.NA

    if author == 'ANONYMOUS' and pd.isna(title) and pd.isna(extract_doi(cr_ref)):
        return None
    return {'authors': author, 'year': year, 'source_title': title, 'source_title_flag': flag, 'sr_title': sr_title}


def extract_doi(cr_ref):
    """
    Extracts the DOI from a cited reference string.
    
    Parameters:
    ----------
    cr_ref : str
        A single cited reference string.
    
    Returns:
    -------
    str
        The DOI extracted from the reference, or '-' if not found.
    """
    if not isinstance(cr_ref, str):
        return pd.NA  # Return a default value for non-string entries
    
    # Define the DOI regex pattern
    doi_regex = r'\b10\.\d{4,9}/[-._;()/:A-Z0-9]+\b'
    
    # Find all DOI matches (case-insensitive)
    dois = re.findall(doi_regex, cr_ref, re.IGNORECASE)
    
    # Normalize DOIs to lowercase for consistency
    dois = [doi.lower() for doi in dois]
    
    if not dois:
        return pd.NA  # No DOI found

    # Check if all DOIs are identical
    if all(doi == dois[0] for doi in dois):
        return dois[0]
    else:
        # If DOIs are different, return the first one
        return dois[0]

def get_wos_references(wos_df_1):
    """
    Extracts the cited references of the WoS articles.

    Parameters:
    ----------
    wos_df_1 : pd.DataFrame
        WoS articles, with 'SR', 'source_title' and 'references' (separated by '; ').

    Returns:
    -------
    tuple of pd.DataFrame
        - One row per reference: 'source_title', 'CR_ref', 'authors', 'year', 'doi', 'SR_ref' and
          'source_title_flag' (why the title should be reviewed, or NA).
        - Citations: 'SR' of the article and 'SR_ref' of the reference.

    Raises:
    ------
    ValueError
        If the input DataFrame does not contain the required columns.
    """
    required_columns = ['source_title', 'references', 'SR']
    
    # Check if required columns are present in the input DataFrame
    missing_columns = [col for col in required_columns if col not in wos_df_1.columns]
    if missing_columns:
        raise ValueError(f"The input DataFrame is missing the following required column(s): {', '.join(missing_columns)}")
    
    # Select only 'source_title' and 'references' columns
    wos_df = wos_df_1[required_columns].copy()
    
    # Replace NaN values in 'references' with empty strings to prevent errors during splitting
    wos_df['references'] = wos_df['references'].fillna('')
    
    # Ensure all 'references' entries are strings
    wos_df['references'] = wos_df['references'].astype(str)
    
    # Split the 'references' column by '; ' to separate individual references
    wos_df['CR_ref'] = wos_df['references'].str.split('; ')
    
    # Explode the 'CR_ref' column to create a new row for each reference
    wos_exploded_df = wos_df.explode('CR_ref').reset_index(drop=True)
    
    # Remove any leading/trailing whitespace from 'CR_ref'
    wos_exploded_df['CR_ref'] = wos_exploded_df['CR_ref'].str.strip()

    # Records without references, and references that identify no work, are left out
    parsed = wos_exploded_df['CR_ref'].map(parse_wos_reference)
    wos_exploded_df = wos_exploded_df[parsed.notna()].reset_index(drop=True)
    parsed = parsed.dropna().tolist()
    for col in ['authors', 'year', 'source_title', 'source_title_flag', 'sr_title']:
        wos_exploded_df[col] = pd.Series([p[col] for p in parsed], dtype=object)

    # Apply the 'extract_doi' function to create the 'doi' column
    wos_exploded_df['doi'] = wos_exploded_df['CR_ref'].apply(extract_doi)

    # Create 'SR_ref' by concatenating 'authors', 'year' and the title
    wos_exploded_df['SR_ref'] = [
        ', '.join('' if pd.isna(p[k]) else p[k] for k in ('authors', 'year', 'sr_title')) for p in parsed
    ]

    final_df = wos_exploded_df[['source_title', 'CR_ref', 'authors', 'year', 'doi', 'SR_ref', 'source_title_flag']].copy()
    wos_citation = wos_exploded_df[['SR', 'SR_ref']].copy()
    
    return final_df, wos_citation
